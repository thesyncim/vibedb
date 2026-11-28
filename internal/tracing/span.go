package tracing

import (
	"context"
	"math"
	"sync/atomic"
	"time"
)

// MaxInlineAttrs is the fixed number of attributes stored inline on each SpanData
// without any slice or heap allocation.
const MaxInlineAttrs = 8

// SpanKind represents the role a span plays in a trace, matching the OTLP enum values.
type SpanKind uint8

const (
	SpanKindUnspecified SpanKind = 0
	SpanKindInternal    SpanKind = 1
	SpanKindServer      SpanKind = 2
	SpanKindClient      SpanKind = 3
	SpanKindProducer    SpanKind = 4
	SpanKindConsumer    SpanKind = 5
)

// StatusCode represents the canonical status of a span, matching the OTLP enum values.
type StatusCode uint8

const (
	StatusUnset StatusCode = 0
	StatusOK    StatusCode = 1
	StatusError StatusCode = 2
)

// AttrKind discriminates the value stored inside an Attr.
type AttrKind uint8

const (
	AttrInvalid AttrKind = iota
	AttrString
	AttrInt64
	AttrUint64
	AttrFloat64
	AttrBool
)

// Attr is a zero-boxing key-value attribute stored inline in SpanData.
// Numeric and boolean values are encoded directly in Num without interface boxing.
type Attr struct {
	Key  string
	Str  string
	Num  uint64
	Kind AttrKind
}

// StringAttr constructs a string attribute.
func StringAttr(key, val string) Attr {
	return Attr{Key: key, Str: val, Kind: AttrString}
}

// Int64Attr constructs a signed 64-bit integer attribute.
func Int64Attr(key string, val int64) Attr {
	return Attr{Key: key, Num: uint64(val), Kind: AttrInt64}
}

// Uint64Attr constructs an unsigned 64-bit integer attribute.
func Uint64Attr(key string, val uint64) Attr {
	return Attr{Key: key, Num: val, Kind: AttrUint64}
}

// Float64Attr constructs a 64-bit floating-point attribute.
func Float64Attr(key string, val float64) Attr {
	return Attr{Key: key, Num: math.Float64bits(val), Kind: AttrFloat64}
}

// BoolAttr constructs a boolean attribute.
func BoolAttr(key string, val bool) Attr {
	var n uint64
	if val {
		n = 1
	}
	return Attr{Key: key, Num: n, Kind: AttrBool}
}

// Int64Value returns the signed integer value of an AttrInt64 attribute.
func (a Attr) Int64Value() int64 { return int64(a.Num) }

// Uint64Value returns the unsigned integer value of an AttrUint64 attribute.
func (a Attr) Uint64Value() uint64 { return a.Num }

// Float64Value returns the float64 value of an AttrFloat64 attribute.
func (a Attr) Float64Value() float64 { return math.Float64frombits(a.Num) }

// BoolValue returns the bool value of an AttrBool attribute.
func (a Attr) BoolValue() bool { return a.Num != 0 }

// StringValue returns the string value of an AttrString attribute.
func (a Attr) StringValue() string { return a.Str }

// SpanData is the completed, self-contained value representation of a finished span
// enqueued into the bounded ring buffer and passed to SpanExporter.
type SpanData struct {
	Name              string
	Context           SpanContext
	ParentSpanID      SpanID
	Kind              SpanKind
	StartTimeUnixNano int64
	EndTimeUnixNano   int64
	StatusCode        StatusCode
	StatusMessage     string
	Attrs             [MaxInlineAttrs]Attr
	AttrCount         uint8
	DroppedAttrs      uint32
}

// Attributes returns the populated prefix of inline attributes.
func (d *SpanData) Attributes() []Attr {
	return d.Attrs[:d.AttrCount]
}

// SpanOption configures a span at creation time without allocating closures.
type SpanOption struct {
	kind      SpanKind
	hasKind   bool
	startNano int64
	hasStart  bool
	attr      Attr
	hasAttr   bool
}

// WithSpanKind sets the SpanKind of a new span.
func WithSpanKind(kind SpanKind) SpanOption {
	return SpanOption{kind: kind, hasKind: true}
}

// WithStartTime overrides the start timestamp of a new span.
func WithStartTime(t time.Time) SpanOption {
	return SpanOption{startNano: t.UnixNano(), hasStart: true}
}

// WithAttr attaches an initial attribute to a new span.
func WithAttr(a Attr) SpanOption {
	return SpanOption{attr: a, hasAttr: true}
}

type spanRecord struct {
	data   SpanData
	tracer *Tracer
	gen    atomic.Uint64 // odd while active, even while idle/pooled
}

func (r *spanRecord) setAttr(a Attr) {
	if a.Key == "" || a.Kind == AttrInvalid {
		return
	}
	n := int(r.data.AttrCount)
	for i := 0; i < n; i++ {
		if r.data.Attrs[i].Key == a.Key {
			r.data.Attrs[i] = a
			return
		}
	}
	if n < MaxInlineAttrs {
		r.data.Attrs[n] = a
		r.data.AttrCount++
		return
	}
	r.data.DroppedAttrs++
}

// Span is a lightweight handle to an in-flight span.
// A zero-value Span is a no-op with zero heap allocations on all operations.
type Span struct {
	rec *spanRecord
	gen uint64
}

// IsRecording reports whether this span is actively recording events and attributes.
func (s Span) IsRecording() bool {
	return s.rec != nil && s.rec.gen.Load() == s.gen
}

// SpanContext returns the SpanContext associated with this span, or an invalid
// zero SpanContext for a no-op or ended span.
func (s Span) SpanContext() SpanContext {
	if s.rec == nil || s.rec.gen.Load() != s.gen {
		return SpanContext{}
	}
	return s.rec.data.Context
}

// SetAttr records a single inline attribute on the span.
// If more than MaxInlineAttrs distinct keys are set, excess attributes are dropped
// and counted in DroppedAttrs.
func (s Span) SetAttr(a Attr) {
	if s.rec == nil || s.rec.gen.Load() != s.gen {
		return
	}
	s.rec.setAttr(a)
}

// SetAttrs records multiple inline attributes on the span.
func (s Span) SetAttrs(attrs ...Attr) {
	if s.rec == nil || s.rec.gen.Load() != s.gen {
		return
	}
	for _, a := range attrs {
		s.rec.setAttr(a)
	}
}

// SetStatus sets the canonical status code and optional description on the span.
func (s Span) SetStatus(code StatusCode, msg string) {
	if s.rec == nil || s.rec.gen.Load() != s.gen {
		return
	}
	s.rec.data.StatusCode = code
	s.rec.data.StatusMessage = msg
}

// RecordError marks the span as errored using err.Error() when err is non-nil.
func (s Span) RecordError(err error) {
	if err == nil || s.rec == nil || s.rec.gen.Load() != s.gen {
		return
	}
	s.rec.data.StatusCode = StatusError
	s.rec.data.StatusMessage = err.Error()
}

// End finishes the span and enqueues its SpanData into the tracer's bounded ring buffer.
// Calling End more than once or on a no-op Span is safe and has no effect.
func (s Span) End() {
	if s.rec == nil {
		return
	}
	if !s.rec.gen.CompareAndSwap(s.gen, s.gen+1) {
		return
	}
	t := s.rec.tracer
	s.rec.data.EndTimeUnixNano = t.nowUnixNano()
	t.enqueueSpan(s.rec.data)
	s.rec.data = SpanData{}
	s.rec.tracer = nil
	t.recordPool.Put(s.rec)
}

type spanContextKey struct{}

type spanContextHolder struct {
	context.Context
	sc SpanContext
}

func (h *spanContextHolder) Value(key any) any {
	if key == (spanContextKey{}) {
		return h.sc
	}
	return h.Context.Value(key)
}

// ContextWithSpanContext returns a child context carrying sc.
// If ctx is nil, context.Background() is used.
func ContextWithSpanContext(ctx context.Context, sc SpanContext) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if !sc.IsValid() {
		return ctx
	}
	return &spanContextHolder{Context: ctx, sc: sc}
}

// SpanContextFromContext extracts a valid SpanContext from ctx, if present.
func SpanContextFromContext(ctx context.Context) (SpanContext, bool) {
	if ctx == nil {
		return SpanContext{}, false
	}
	if h, ok := ctx.(*spanContextHolder); ok {
		return h.sc, h.sc.IsValid()
	}
	if sc, ok := ctx.Value(spanContextKey{}).(SpanContext); ok && sc.IsValid() {
		return sc, true
	}
	return SpanContext{}, false
}
