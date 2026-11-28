package tracing

const (
	// TraceparentLen is the exact byte length of a W3C Trace Context v00 traceparent header:
	// "00-" (3) + trace-id (32) + "-" (1) + span-id (16) + "-" (1) + flags (2) = 55 bytes.
	TraceparentLen = 55

	// BinarySpanContextLen is the exact byte length of the compact binary SpanContext encoding:
	// TraceID (16) + SpanID (8) + TraceFlags (1) = 25 bytes.
	BinarySpanContextLen = 25

	// FlagSampled indicates that the caller may have recorded trace data.
	FlagSampled TraceFlags = 0x01
)

// TraceID is a 16-byte globally unique identifier for a trace.
type TraceID [16]byte

// SpanID is an 8-byte unique identifier for a span within a trace.
type SpanID [8]byte

// TraceFlags is the 8-bit W3C trace flags field.
type TraceFlags uint8

// SpanContext is the immutable, pointer-free propagation context for a span.
// Because it contains no pointers, it is invisible to the Go garbage collector.
type SpanContext struct {
	TraceID TraceID
	SpanID  SpanID
	Flags   TraceFlags
	Remote  bool
}

// IsValid reports whether id is non-zero.
func (id TraceID) IsValid() bool {
	return id != TraceID{}
}

// AppendHex appends the 32-byte lowercase hexadecimal encoding of id to dst.
func (id TraceID) AppendHex(dst []byte) []byte {
	return appendHex(dst, id[:])
}

// String returns the 32-byte lowercase hexadecimal representation of id.
func (id TraceID) String() string {
	var buf [32]byte
	encodeHex(buf[:], id[:])
	return string(buf[:])
}

// IsValid reports whether id is non-zero.
func (id SpanID) IsValid() bool {
	return id != SpanID{}
}

// AppendHex appends the 16-byte lowercase hexadecimal encoding of id to dst.
func (id SpanID) AppendHex(dst []byte) []byte {
	return appendHex(dst, id[:])
}

// String returns the 16-byte lowercase hexadecimal representation of id.
func (id SpanID) String() string {
	var buf [16]byte
	encodeHex(buf[:], id[:])
	return string(buf[:])
}

// IsSampled reports whether the W3C sampled flag (bit 0) is set.
func (f TraceFlags) IsSampled() bool {
	return f&FlagSampled != 0
}

// IsValid reports whether sc has both a valid (non-zero) TraceID and SpanID.
func (sc SpanContext) IsValid() bool {
	return sc.TraceID.IsValid() && sc.SpanID.IsValid()
}

// IsSampled reports whether the sampled flag is set on sc.
func (sc SpanContext) IsSampled() bool {
	return sc.Flags.IsSampled()
}

const hexTable = "0123456789abcdef"

// hexDecodeTable maps ASCII bytes to their lowercase hex nibble value (0..15),
// or 0xff for any invalid character (including uppercase A-F).
var hexDecodeTable = [256]byte{
	'0': 0, '1': 1, '2': 2, '3': 3, '4': 4,
	'5': 5, '6': 6, '7': 7, '8': 8, '9': 9,
	'a': 10, 'b': 11, 'c': 12, 'd': 13, 'e': 14, 'f': 15,
}

func init() {
	for i := range hexDecodeTable {
		c := byte(i)
		switch {
		case c >= '0' && c <= '9':
			hexDecodeTable[i] = c - '0'
		case c >= 'a' && c <= 'f':
			hexDecodeTable[i] = c - 'a' + 10
		default:
			hexDecodeTable[i] = 0xff
		}
	}
}

func encodeHex(dst, src []byte) {
	for i, b := range src {
		dst[i*2] = hexTable[b>>4]
		dst[i*2+1] = hexTable[b&0x0f]
	}
}

func appendHex(dst, src []byte) []byte {
	n := len(dst)
	need := len(src) * 2
	if cap(dst)-n < need {
		grown := make([]byte, n, n+need)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:n+need]
	encodeHex(dst[n:], src)
	return dst
}

// AppendTraceparent appends a W3C Trace Context v00 traceparent header value
// ("00-<32hex>-<16hex>-<2hex>") to dst with zero heap allocations when dst has
// at least TraceparentLen bytes of spare capacity.
func AppendTraceparent(dst []byte, sc SpanContext) []byte {
	n := len(dst)
	if cap(dst)-n < TraceparentLen {
		grown := make([]byte, n, n+TraceparentLen)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:n+TraceparentLen]
	out := dst[n:]
	out[0] = '0'
	out[1] = '0'
	out[2] = '-'
	encodeHex(out[3:35], sc.TraceID[:])
	out[35] = '-'
	encodeHex(out[36:52], sc.SpanID[:])
	out[52] = '-'
	out[53] = hexTable[sc.Flags>>4]
	out[54] = hexTable[sc.Flags&0x0f]
	return dst
}

// ParseTraceparent parses a W3C Trace Context Level 1 traceparent header value.
// It rejects version "ff", uppercase hex, all-zero TraceID or SpanID, invalid
// delimiters, and malformed lengths. Future versions ("01".."fe") are parsed
// using the v00 prefix when either exact length 55 or followed by "-<fields>".
func ParseTraceparent(s string) (SpanContext, bool) {
	if len(s) < TraceparentLen {
		return SpanContext{}, false
	}
	if s[2] != '-' || s[35] != '-' || s[52] != '-' {
		return SpanContext{}, false
	}

	ver, ok := decodeHexByte(s[0], s[1])
	if !ok || ver == 0xff {
		return SpanContext{}, false
	}

	if ver == 0x00 {
		if len(s) != TraceparentLen {
			return SpanContext{}, false
		}
	} else if len(s) > TraceparentLen {
		// Future versions allow extra hyphen-delimited fields after byte 55.
		if s[TraceparentLen] != '-' || len(s) == TraceparentLen+1 {
			return SpanContext{}, false
		}
		for i := TraceparentLen + 1; i < len(s); i++ {
			c := s[i]
			if c < 0x21 || c > 0x7e {
				return SpanContext{}, false
			}
		}
	}

	var sc SpanContext
	var traceOr byte
	for i := 0; i < 16; i++ {
		b, ok := decodeHexByte(s[3+i*2], s[4+i*2])
		if !ok {
			return SpanContext{}, false
		}
		sc.TraceID[i] = b
		traceOr |= b
	}
	if traceOr == 0 {
		return SpanContext{}, false
	}

	var spanOr byte
	for i := 0; i < 8; i++ {
		b, ok := decodeHexByte(s[36+i*2], s[37+i*2])
		if !ok {
			return SpanContext{}, false
		}
		sc.SpanID[i] = b
		spanOr |= b
	}
	if spanOr == 0 {
		return SpanContext{}, false
	}

	flags, ok := decodeHexByte(s[53], s[54])
	if !ok {
		return SpanContext{}, false
	}
	sc.Flags = TraceFlags(flags)
	sc.Remote = true
	return sc, true
}

func decodeHexByte(hi, lo byte) (byte, bool) {
	h := hexDecodeTable[hi]
	l := hexDecodeTable[lo]
	if (h|l)&0xf0 != 0 {
		return 0, false
	}
	return (h << 4) | l, true
}

// AppendBinary appends the compact 25-byte binary representation of sc to dst
// (16-byte TraceID || 8-byte SpanID || 1-byte TraceFlags).
func AppendBinary(dst []byte, sc SpanContext) []byte {
	n := len(dst)
	if cap(dst)-n < BinarySpanContextLen {
		grown := make([]byte, n, n+BinarySpanContextLen)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:n+BinarySpanContextLen]
	out := dst[n:]
	copy(out[0:16], sc.TraceID[:])
	copy(out[16:24], sc.SpanID[:])
	out[24] = byte(sc.Flags)
	return dst
}

// DecodeBinary decodes a compact 25-byte binary SpanContext produced by AppendBinary.
// It rejects slices whose length is not BinarySpanContextLen or that contain an
// all-zero TraceID or SpanID.
func DecodeBinary(src []byte) (SpanContext, bool) {
	if len(src) != BinarySpanContextLen {
		return SpanContext{}, false
	}
	var sc SpanContext
	copy(sc.TraceID[:], src[0:16])
	copy(sc.SpanID[:], src[16:24])
	sc.Flags = TraceFlags(src[24])
	if !sc.IsValid() {
		return SpanContext{}, false
	}
	sc.Remote = true
	return sc, true
}
