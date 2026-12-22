// Package telemetry provides zero-dependency OpenTelemetry distributed tracing
// for VibeDB, including W3C Trace Context propagation, compact binary RPC
// propagation, deterministic sampling, zero-allocation disabled fast paths,
// and an async batched OTLP/HTTP JSON exporter.
package telemetry

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

const (
	// TraceparentHeader is the canonical W3C Trace Context traceparent header.
	TraceparentHeader = "traceparent"
	// TracestateHeader is the canonical W3C Trace Context tracestate header.
	TracestateHeader = "tracestate"

	// FlagSampled indicates the caller recorded/sampled the trace (W3C bit 0).
	FlagSampled TraceFlags = 0x01

	// BinaryCarrierSize is the fixed byte length of the compact binary trace
	// propagation format: 16-byte TraceID + 8-byte SpanID + 1-byte TraceFlags.
	BinaryCarrierSize = 25

	traceparentLen       = 55 // "00-" (3) + 32 + "-" (1) + 16 + "-" (1) + 2
	maxTracestateMembers = 32
)

var (
	// ErrInvalidTraceparent is returned when a W3C traceparent header fails strict validation.
	ErrInvalidTraceparent = errors.New("telemetry: invalid W3C traceparent")
	// ErrInvalidTracestate is returned when a W3C tracestate header fails validation.
	ErrInvalidTracestate = errors.New("telemetry: invalid W3C tracestate")
	// ErrInvalidSpanContext is returned when encoding or decoding an invalid SpanContext.
	ErrInvalidSpanContext = errors.New("telemetry: invalid span context")
	// ErrInvalidBinaryCarrier is returned when a binary carrier does not match the fixed 25-byte format.
	ErrInvalidBinaryCarrier = errors.New("telemetry: invalid binary trace carrier")
)

// TraceID is a 16-byte globally unique identifier for a distributed trace.
type TraceID [16]byte

// IsZero reports whether the TraceID is all zeros (invalid per W3C spec).
func (id TraceID) IsZero() bool {
	return id == (TraceID{})
}

// String encodes the TraceID as 32 lowercase hexadecimal characters.
func (id TraceID) String() string {
	var buf [32]byte
	hex.Encode(buf[:], id[:])
	return string(buf[:])
}

// SpanID is an 8-byte identifier for a single span within a trace.
type SpanID [8]byte

// IsZero reports whether the SpanID is all zeros (invalid per W3C spec).
func (id SpanID) IsZero() bool {
	return id == (SpanID{})
}

// String encodes the SpanID as 16 lowercase hexadecimal characters.
func (id SpanID) String() string {
	var buf [16]byte
	hex.Encode(buf[:], id[:])
	return string(buf[:])
}

// TraceFlags holds the 8-bit W3C trace-flags field.
type TraceFlags byte

// IsSampled reports whether the sampled flag (bit 0) is set.
func (f TraceFlags) IsSampled() bool {
	return f&FlagSampled != 0
}

// SpanContext holds the immutable propagating portion of a Span.
type SpanContext struct {
	TraceID    TraceID
	SpanID     SpanID
	Flags      TraceFlags
	TraceState string
	Remote     bool
}

// IsValid reports whether both TraceID and SpanID are non-zero.
func (sc SpanContext) IsValid() bool {
	return !sc.TraceID.IsZero() && !sc.SpanID.IsZero()
}

// IsSampled reports whether the SpanContext has the sampled bit set.
func (sc SpanContext) IsSampled() bool {
	return sc.Flags.IsSampled()
}

// Traceparent formats the SpanContext as a W3C Trace Context v00 traceparent
// string ("00-<trace-id>-<span-id>-<flags>"). Returns "" if sc is invalid.
func (sc SpanContext) Traceparent() string {
	if !sc.IsValid() {
		return ""
	}
	var buf [traceparentLen]byte
	buf[0] = '0'
	buf[1] = '0'
	buf[2] = '-'
	hex.Encode(buf[3:35], sc.TraceID[:])
	buf[35] = '-'
	hex.Encode(buf[36:52], sc.SpanID[:])
	buf[52] = '-'
	var flagByte [1]byte
	flagByte[0] = byte(sc.Flags)
	hex.Encode(buf[53:55], flagByte[:])
	return string(buf[:])
}

// ParseTraceparent strictly parses a W3C Trace Context version "00" traceparent
// header. It enforces exact length (55 bytes), version "00", lowercase hex,
// non-zero 16-byte TraceID, non-zero 8-byte SpanID, and 1-byte trace-flags.
func ParseTraceparent(header string) (SpanContext, error) {
	s := trimOWS(header)
	if len(s) != traceparentLen {
		return SpanContext{}, fmt.Errorf("%w: length %d, want %d", ErrInvalidTraceparent, len(s), traceparentLen)
	}
	if s[2] != '-' || s[35] != '-' || s[52] != '-' {
		return SpanContext{}, fmt.Errorf("%w: malformed field delimiters", ErrInvalidTraceparent)
	}
	if s[0] != '0' || s[1] != '0' {
		return SpanContext{}, fmt.Errorf("%w: unsupported version %q", ErrInvalidTraceparent, s[0:2])
	}

	var sc SpanContext
	if err := decodeLowerHex(sc.TraceID[:], s[3:35]); err != nil {
		return SpanContext{}, fmt.Errorf("%w: trace-id: %v", ErrInvalidTraceparent, err)
	}
	if sc.TraceID.IsZero() {
		return SpanContext{}, fmt.Errorf("%w: all-zero trace-id", ErrInvalidTraceparent)
	}
	if err := decodeLowerHex(sc.SpanID[:], s[36:52]); err != nil {
		return SpanContext{}, fmt.Errorf("%w: parent-id: %v", ErrInvalidTraceparent, err)
	}
	if sc.SpanID.IsZero() {
		return SpanContext{}, fmt.Errorf("%w: all-zero parent-id", ErrInvalidTraceparent)
	}
	var flags [1]byte
	if err := decodeLowerHex(flags[:], s[53:55]); err != nil {
		return SpanContext{}, fmt.Errorf("%w: trace-flags: %v", ErrInvalidTraceparent, err)
	}
	sc.Flags = TraceFlags(flags[0])
	sc.Remote = true
	return sc, nil
}

// ParseTracestate validates and canonicalizes a W3C Trace Context tracestate
// header. Empty headers return ("", nil).
func ParseTracestate(header string) (string, error) {
	trimmed := trimOWS(header)
	if trimmed == "" {
		return "", nil
	}
	var seen [maxTracestateMembers]string
	var out [maxTracestateMembers]string
	n := 0
	canonical := true
	rem := trimmed
	for {
		var raw string
		if comma := strings.IndexByte(rem, ','); comma >= 0 {
			raw = rem[:comma]
			rem = rem[comma+1:]
			if rem == "" {
				canonical = false
			}
		} else {
			raw = rem
			rem = ""
		}
		member := trimOWS(raw)
		if member == "" {
			canonical = false
		} else {
			if len(member) != len(raw) {
				canonical = false
			}
			if n >= maxTracestateMembers {
				return "", fmt.Errorf("%w: exceeds %d members", ErrInvalidTracestate, maxTracestateMembers)
			}
			eq := strings.IndexByte(member, '=')
			if eq <= 0 || eq == len(member)-1 {
				return "", fmt.Errorf("%w: malformed member %q", ErrInvalidTracestate, member)
			}
			key := member[:eq]
			val := member[eq+1:]
			if !validTracestateKey(key) {
				return "", fmt.Errorf("%w: invalid key %q", ErrInvalidTracestate, key)
			}
			if !validTracestateValue(val) {
				return "", fmt.Errorf("%w: invalid value for key %q", ErrInvalidTracestate, key)
			}
			for i := range n {
				if seen[i] == key {
					return "", fmt.Errorf("%w: duplicate key %q", ErrInvalidTracestate, key)
				}
			}
			seen[n] = key
			out[n] = member
			n++
		}
		if rem == "" {
			break
		}
	}
	if canonical {
		return trimmed, nil
	}
	return strings.Join(out[:n], ","), nil
}

func validTracestateKey(key string) bool {
	if at := strings.IndexByte(key, '@'); at >= 0 {
		// Multi-tenant key: tenant@system
		tenant := key[:at]
		system := key[at+1:]
		if len(tenant) == 0 || len(tenant) > 241 || len(system) == 0 || len(system) > 14 {
			return false
		}
		if strings.IndexByte(system, '@') >= 0 {
			return false
		}
		if !isLowerAlphaNum(tenant[0]) {
			return false
		}
		for i := 1; i < len(tenant); i++ {
			if !isTracestateKeyChar(tenant[i]) {
				return false
			}
		}
		return validSimpleTracestateKey(system, 14)
	}
	return validSimpleTracestateKey(key, 256)
}

func validSimpleTracestateKey(key string, maxLen int) bool {
	if len(key) == 0 || len(key) > maxLen {
		return false
	}
	if key[0] < 'a' || key[0] > 'z' {
		return false
	}
	for i := 1; i < len(key); i++ {
		if !isTracestateKeyChar(key[i]) {
			return false
		}
	}
	return true
}

func isLowerAlphaNum(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
}

func isTracestateKeyChar(b byte) bool {
	return isLowerAlphaNum(b) || b == '_' || b == '-' || b == '*' || b == '/'
}

func validTracestateValue(val string) bool {
	if len(val) == 0 || len(val) > 256 {
		return false
	}
	if val[len(val)-1] == ' ' {
		return false
	}
	for i := 0; i < len(val); i++ {
		b := val[i]
		if b < 0x20 || b > 0x7e || b == ',' || b == '=' {
			return false
		}
	}
	return true
}

func trimOWS(s string) string {
	start := 0
	for start < len(s) && (s[start] == ' ' || s[start] == '\t') {
		start++
	}
	end := len(s)
	for end > start && (s[end-1] == ' ' || s[end-1] == '\t') {
		end--
	}
	return s[start:end]
}

func decodeLowerHex(dst []byte, src string) error {
	if len(src) != len(dst)*2 {
		return errors.New("unexpected hex length")
	}
	for i := range dst {
		hi, ok := lowerHexNibble(src[i*2])
		if !ok {
			return fmt.Errorf("non-lowercase-hex byte %q", src[i*2])
		}
		lo, ok := lowerHexNibble(src[i*2+1])
		if !ok {
			return fmt.Errorf("non-lowercase-hex byte %q", src[i*2+1])
		}
		dst[i] = (hi << 4) | lo
	}
	return nil
}

func lowerHexNibble(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	default:
		return 0, false
	}
}

// EncodeBinary encodes a valid SpanContext into the fixed 25-byte compact
// binary carrier for internal RPC propagation:
//
//	bytes [0:16]  = TraceID
//	bytes [16:24] = SpanID
//	byte  [24]    = TraceFlags
func EncodeBinary(sc SpanContext) ([BinaryCarrierSize]byte, error) {
	var out [BinaryCarrierSize]byte
	if !sc.IsValid() {
		return out, ErrInvalidSpanContext
	}
	copy(out[0:16], sc.TraceID[:])
	copy(out[16:24], sc.SpanID[:])
	out[24] = byte(sc.Flags)
	return out, nil
}

// EncodeBinaryInto encodes a valid SpanContext into dst without allocating.
// dst must have length at least BinaryCarrierSize (25).
func EncodeBinaryInto(sc SpanContext, dst []byte) error {
	if !sc.IsValid() {
		return ErrInvalidSpanContext
	}
	if len(dst) < BinaryCarrierSize {
		return fmt.Errorf("%w: buffer length %d < %d", ErrInvalidBinaryCarrier, len(dst), BinaryCarrierSize)
	}
	copy(dst[0:16], sc.TraceID[:])
	copy(dst[16:24], sc.SpanID[:])
	dst[24] = byte(sc.Flags)
	return nil
}

// DecodeBinary decodes a fixed 25-byte compact binary carrier into a remote
// SpanContext. Rejects buffers whose length is not 25 or whose TraceID/SpanID
// is all zeros.
func DecodeBinary(b []byte) (SpanContext, error) {
	if len(b) != BinaryCarrierSize {
		return SpanContext{}, fmt.Errorf("%w: length %d, want %d", ErrInvalidBinaryCarrier, len(b), BinaryCarrierSize)
	}
	var sc SpanContext
	copy(sc.TraceID[:], b[0:16])
	copy(sc.SpanID[:], b[16:24])
	sc.Flags = TraceFlags(b[24])
	sc.Remote = true
	if !sc.IsValid() {
		return SpanContext{}, fmt.Errorf("%w: zero trace or span ID", ErrInvalidBinaryCarrier)
	}
	return sc, nil
}

type spanContextKey struct{}
type activeSpanKey struct{}

// ContextWithSpanContext attaches a SpanContext to ctx without creating a Span.
func ContextWithSpanContext(ctx context.Context, sc SpanContext) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, spanContextKey{}, sc)
}

// SpanContextFromContext returns the SpanContext associated with ctx, checking
// the active Span first and then any extracted remote SpanContext.
func SpanContextFromContext(ctx context.Context) SpanContext {
	if ctx == nil {
		return SpanContext{}
	}
	if rec, ok := ctx.Value(activeSpanKey{}).(*spanRecord); ok && rec != nil {
		return rec.sc
	}
	if sc, ok := ctx.Value(spanContextKey{}).(SpanContext); ok {
		return sc
	}
	return SpanContext{}
}

// SpanFromContext returns the active Span stored in ctx, or a non-recording
// noop Span if none is present.
func SpanFromContext(ctx context.Context) Span {
	if ctx == nil {
		return Span{}
	}
	if rec, ok := ctx.Value(activeSpanKey{}).(*spanRecord); ok && rec != nil {
		return Span{rec: rec}
	}
	return Span{}
}

// InjectHTTP writes W3C traceparent (and tracestate if present) headers from
// ctx into h. It is a no-op if h is nil or ctx has no valid SpanContext.
func InjectHTTP(ctx context.Context, h http.Header) {
	if h == nil || ctx == nil {
		return
	}
	sc := SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return
	}
	h.Set(TraceparentHeader, sc.Traceparent())
	if sc.TraceState != "" {
		h.Set(TracestateHeader, sc.TraceState)
	}
}

// ExtractHTTP extracts a W3C Trace Context from h and stores it as a remote
// SpanContext on ctx. If traceparent is missing or invalid, ctx is returned
// unchanged without allocating. Invalid tracestate values are ignored per W3C
// Trace Context specification.
func ExtractHTTP(ctx context.Context, h http.Header) context.Context {
	if h == nil {
		return ctx
	}
	tp := h.Get(TraceparentHeader)
	if tp == "" {
		return ctx
	}
	sc, err := ParseTraceparent(tp)
	if err != nil {
		return ctx
	}
	if vals := h.Values(TracestateHeader); len(vals) > 0 {
		if ts, tsErr := ParseTracestate(strings.Join(vals, ",")); tsErr == nil {
			sc.TraceState = ts
		}
	}
	return ContextWithSpanContext(ctx, sc)
}
