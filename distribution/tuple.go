package distribution

import (
	"bytes"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/orderedkey"
)

// TupleVersion identifies the current tuple codec. Column order, spelling,
// type, mapper version, mapper parameters, and tuple version
// together form placement identity.
type TupleVersion uint32

// CurrentTupleVersion identifies the only tuple codec this unreleased build
// accepts. Its byte format is placement identity and must not change without
// regenerating every dependent placement artifact in the same change.
const CurrentTupleVersion TupleVersion = 1

// TupleCodec appends canonical scalar and tuple encodings. Two scalars (or
// tuples) compare equal for placement purposes
// exactly when their appended bytes are equal; no Go equality, source
// spelling, float conversion, or textual concatenation participates.
type TupleCodec interface {
	// AppendScalar appends value's canonical encoding to dst and returns the
	// extended slice. It reports a typed error and returns dst unmodified for
	// a Scalar outside the closed placement scalar set.
	AppendScalar(dst []byte, value Scalar) ([]byte, error)
	// AppendTuple appends each value's canonical encoding to dst in order and
	// returns the extended slice. Every scalar's encoding is self-delimiting,
	// so concatenation is unambiguous: no scalar's bytes can be mistaken for
	// a prefix of another's across a tuple boundary. On error dst holds
	// whatever prefix of values was already appended.
	AppendTuple(dst []byte, values []Scalar) ([]byte, error)
	// Version reports the current codec identifier.
	Version() TupleVersion
}

// CurrentTupleCodec is the only supported placement tuple codec.
var CurrentTupleCodec TupleCodec = tupleCodec{}

type tupleCodec struct{}

func (tupleCodec) AppendScalar(dst []byte, value Scalar) ([]byte, error) {
	return appendScalar(dst, value)
}

func (tupleCodec) AppendTuple(dst []byte, values []Scalar) ([]byte, error) {
	return appendTuple(dst, values)
}

func (tupleCodec) Version() TupleVersion {
	return CurrentTupleVersion
}

// Every scalar encoding is self-delimiting and strictly lexicographically
// order-preserving: bytes.Compare(enc(t1), enc(t2)) matches SQL tuple ordering
// (Number < String, exact numeric order for Numbers, unsigned byte order for
// Strings). Tag 0x00 is reserved and never emitted, so a zeroed buffer can
// never be mistaken for a valid scalar.
//
// Tag values match internal/orderedkey's ascending domain so global secondary
// index keys and local ordered index keys share the same scalar wire format.
const (
	tagNumber byte = 0x30
	tagString byte = 0x40
)

func appendScalar(dst []byte, value Scalar) ([]byte, error) {
	switch value.kind {
	case KindString:
		return appendStringScalar(dst, value.data), nil
	case KindNumber:
		return appendNumberScalar(dst, value.data)
	default:
		return dst, &UnsupportedScalarError{Kind: value.kind}
	}
}

func appendTuple(dst []byte, values []Scalar) ([]byte, error) {
	for i := range values {
		var err error
		dst, err = appendScalar(dst, values[i])
		if err != nil {
			return dst, err
		}
	}
	return dst, nil
}

// CanonicalTuplePrefixLen validates the first arity scalar frames in raw and
// returns their exact byte length. It does not decode strings or decimal
// spellings and allocates nothing. Callers use it when a storage key appends a
// second tuple after the placement tuple (for example, a non-unique global
// index key followed by its base-row locator).
//
// The result is false for a truncated, non-canonical, or unsupported scalar
// frame. Bytes after the requested prefix are deliberately not inspected.
func CanonicalTuplePrefixLen(raw []byte, arity int) (int, bool) {
	if arity < 1 || arity > KeyspaceWidth {
		return 0, false
	}
	at := 0
	for scalar := 0; scalar < arity; scalar++ {
		next, ok := canonicalScalarEnd(raw, at)
		if !ok {
			return 0, false
		}
		at = next
	}
	return at, true
}

func canonicalScalarEnd(raw []byte, at int) (int, bool) {
	if at < 0 || at >= len(raw) {
		return 0, false
	}
	switch raw[at] {
	case tagString:
		i := at + 1
		for i < len(raw) {
			idx := bytes.IndexByte(raw[i:], 0)
			if idx < 0 {
				return 0, false
			}
			i += idx
			if i+1 >= len(raw) {
				return 0, false
			}
			switch raw[i+1] {
			case 0x00:
				return i + 2, true
			case 0xff:
				i += 2
			default:
				return 0, false
			}
		}
		return 0, false
	case tagNumber:
		return orderedkey.AscendingNumberEnd(raw, at)
	default:
		return 0, false
	}
}

// appendStringScalar appends tagString, s's raw bytes with 0x00 escaped as
// 0x00,0xff, and a 0x00,0x00 terminator. No UTF-8 validation is performed so
// arbitrary binary String scalars remain accepted, while zero-free strings copy
// in one pre-grown write via strings.IndexByte.
func appendStringScalar(dst []byte, s string) []byte {
	idx := strings.IndexByte(s, 0)
	if idx < 0 {
		n := len(s)
		start := len(dst)
		if cap(dst)-start < n+3 {
			dst = slices.Grow(dst, n+3)
		}
		out := dst[start : start+n+3]
		out[0] = tagString
		copy(out[1:1+n], s)
		out[1+n] = 0x00
		out[2+n] = 0x00
		return dst[:start+n+3]
	}
	dst = slices.Grow(dst, len(s)+4)
	dst = append(dst, tagString)
	dst = append(dst, s[:idx]...)
	dst = append(dst, 0x00, 0xff)
	s = s[idx+1:]
	for {
		idx = strings.IndexByte(s, 0)
		if idx < 0 {
			dst = append(dst, s...)
			return append(dst, 0x00, 0x00)
		}
		dst = append(dst, s[:idx]...)
		dst = append(dst, 0x00, 0xff)
		s = s[idx+1:]
	}
}

// appendStringScalarBytes is the []byte counterpart of appendStringScalar,
// avoiding string conversions on document-extraction hot paths.
func appendStringScalarBytes(dst, b []byte) []byte {
	idx := bytes.IndexByte(b, 0)
	if idx < 0 {
		n := len(b)
		start := len(dst)
		if cap(dst)-start < n+3 {
			dst = slices.Grow(dst, n+3)
		}
		out := dst[start : start+n+3]
		out[0] = tagString
		copy(out[1:1+n], b)
		out[1+n] = 0x00
		out[2+n] = 0x00
		return dst[:start+n+3]
	}
	dst = slices.Grow(dst, len(b)+4)
	dst = append(dst, tagString)
	dst = append(dst, b[:idx]...)
	dst = append(dst, 0x00, 0xff)
	b = b[idx+1:]
	for {
		idx = bytes.IndexByte(b, 0)
		if idx < 0 {
			dst = append(dst, b...)
			return append(dst, 0x00, 0x00)
		}
		dst = append(dst, b[:idx]...)
		dst = append(dst, 0x00, 0xff)
		b = b[idx+1:]
	}
}

// appendNumberScalar delegates to internal/orderedkey's ascending base-100
// order-preserving decimal encoder. Equal-valued spellings canonicalize to
// identical bytes and byte comparison matches exact numeric order.
func appendNumberScalar(dst []byte, spelling string) ([]byte, error) {
	out, ok := orderedkey.AppendNumberString(dst, spelling, orderedkey.Ascending)
	if !ok {
		return dst, &InvalidNumberError{Spelling: spelling}
	}
	return out, nil
}
