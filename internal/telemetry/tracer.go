package telemetry

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"sync"
	"syscall"
	"time"
)

// SpanKind represents the role of a span in a trace, using OTLP protobuf enum values.
type SpanKind uint8

const (
	SpanKindUnspecified SpanKind = 0
	SpanKindInternal    SpanKind = 1
	SpanKindServer      SpanKind = 2
	SpanKindClient      SpanKind = 3
	SpanKindProducer    SpanKind = 4
	SpanKindConsumer    SpanKind = 5
)

// StatusCode represents the canonical OpenTelemetry span status code.
type StatusCode uint8

const (
	StatusUnset StatusCode = 0
	StatusOK    StatusCode = 1
	StatusError StatusCode = 2
)

// AttributeType discriminates typed span/event/resource attribute values.
type AttributeType uint8

const (
	AttrTypeString AttributeType = iota + 1
	AttrTypeInt64
	AttrTypeFloat64
	AttrTypeBool
)

// Attribute is a typed key-value pair attached to a span, event, or resource.
type Attribute struct {
	Key      string
	Type     AttributeType
	StrVal   string
	IntVal   int64
	FloatVal float64
	BoolVal  bool
}

// AttrString constructs a string Attribute.
func AttrString(k, v string) Attribute {
	return Attribute{Key: k, Type: AttrTypeString, StrVal: v}
}

// AttrInt constructs an int64 Attribute from an int.
func AttrInt(k string, v int) Attribute {
	return Attribute{Key: k, Type: AttrTypeInt64, IntVal: int64(v)}
}

// AttrInt64 constructs an int64 Attribute.
func AttrInt64(k string, v int64) Attribute {
	return Attribute{Key: k, Type: AttrTypeInt64, IntVal: v}
}

// AttrFloat64 constructs a float64 Attribute.
func AttrFloat64(k string, v float64) Attribute {
	return Attribute{Key: k, Type: AttrTypeFloat64, FloatVal: v}
}

// AttrBool constructs a bool Attribute.
func AttrBool(k string, v bool) Attribute {
	return Attribute{Key: k, Type: AttrTypeBool, BoolVal: v}
}

// Event is a timestamped annotation recorded on a Span.
type Event struct {
	Name       string
	Timestamp  time.Time
	Attributes []Attribute
}

// ReadOnlySpan is an immutable completed span snapshot delivered to a SpanExporter.
type ReadOnlySpan struct {
	Name          string
	Kind          SpanKind
	SpanContext   SpanContext
	ParentSpanID  SpanID
	StartTime     time.Time
	EndTime       time.Time
	Attributes    []Attribute
	Events        []Event
	StatusCode    StatusCode
	StatusMessage string
}

// SpanExporter receives completed sampled spans asynchronously without blocking
// the caller's execution path.
type SpanExporter interface {
	Enqueue(span ReadOnlySpan) bool
	Shutdown(ctx context.Context) error
	DroppedSpans() uint64
}

// TracerConfig configures a Tracer instance.
type TracerConfig struct {
	ServiceName        string
	ServiceVersion     string
	ResourceAttributes []Attribute
	Disabled           bool
	Sampler            Sampler
	Exporter           SpanExporter
	Clock              func() time.Time
}

// Tracer creates and manages distributed tracing spans. A nil or disabled
// Tracer executes on a zero-allocation noop fast path.
type Tracer struct {
	disabled  bool
	neverOnly bool
	sampler   Sampler
	exporter  SpanExporter
	clock     func() time.Time
	rngPool   sync.Pool
}

// NewNoopTracer returns a disabled Tracer whose StartSpan and Span methods
// perform zero heap allocations.
func NewNoopTracer() *Tracer {
	return &Tracer{disabled: true}
}

// NewTracer constructs a Tracer with cfg. If cfg.Disabled is true, the returned
// tracer executes on the zero-allocation noop fast path.
func NewTracer(cfg TracerConfig) *Tracer {
	if cfg.Disabled {
		return NewNoopTracer()
	}
	sampler := cfg.Sampler
	if sampler == nil {
		sampler = ParentBased(AlwaysSample())
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	_, isNever := sampler.(neverSampler)
	t := &Tracer{
		sampler:   sampler,
		exporter:  cfg.Exporter,
		clock:     clock,
		neverOnly: isNever,
	}
	t.rngPool.New = func() any {
		var seed [32]byte
		if _, err := cryptorand.Read(seed[:]); err != nil {
			// Fallback to monotonic time mix if OS CSPRNG fails (should never happen).
			now := uint64(time.Now().UnixNano())
			binary.LittleEndian.PutUint64(seed[0:8], now)
			binary.LittleEndian.PutUint64(seed[8:16], now^0x9e3779b97f4a7c15)
		}
		return rand.NewChaCha8(seed)
	}
	return t
}

// Enabled reports whether the tracer is active (not nil and not disabled).
func (t *Tracer) Enabled() bool {
	return t != nil && !t.disabled
}

// Shutdown flushes and shuts down the tracer's exporter, if configured.
func (t *Tracer) Shutdown(ctx context.Context) error {
	if t == nil || t.exporter == nil {
		return nil
	}
	return t.exporter.Shutdown(ctx)
}

// SpanStartOption configures an individual span created by StartSpan.
type SpanStartOption func(*spanStartConfig)

type spanStartConfig struct {
	kind      SpanKind
	startTime time.Time
	attrs     []Attribute
}

// WithSpanKind sets the SpanKind on the newly started span.
func WithSpanKind(kind SpanKind) SpanStartOption {
	return func(c *spanStartConfig) {
		c.kind = kind
	}
}

// WithStartTime sets an explicit start timestamp on the newly started span.
func WithStartTime(ts time.Time) SpanStartOption {
	return func(c *spanStartConfig) {
		c.startTime = ts
	}
}

// WithAttributes sets initial attributes on the newly started span.
func WithAttributes(attrs ...Attribute) SpanStartOption {
	return func(c *spanStartConfig) {
		c.attrs = append(c.attrs, attrs...)
	}
}

// StartSpan creates a new span derived from any parent SpanContext in ctx.
// When the tracer is nil, disabled, or the span is dropped by the sampler,
// StartSpan returns a non-recording noop Span with 0 heap allocations.
func (t *Tracer) StartSpan(ctx context.Context, name string, opts ...SpanStartOption) (context.Context, Span) {
	if t == nil || t.disabled || t.neverOnly {
		return ctx, Span{}
	}

	parent := SpanContextFromContext(ctx)

	var traceID TraceID
	var parentSpanID SpanID
	if parent.IsValid() {
		traceID = parent.TraceID
		parentSpanID = parent.SpanID
	} else {
		traceID = t.nextTraceID()
	}

	// Only evaluate span options after fast disabled checks.
	var cfg spanStartConfig
	cfg.kind = SpanKindInternal
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	decision := t.sampler.ShouldSample(SamplingParameters{
		ParentContext: parent,
		TraceID:       traceID,
		Name:          name,
		Kind:          cfg.kind,
	})
	if decision == Drop {
		return ctx, Span{}
	}

	spanID := t.nextSpanID()
	var flags TraceFlags
	if decision == RecordAndSample {
		flags = FlagSampled
	}
	startTime := cfg.startTime
	if startTime.IsZero() {
		startTime = t.clock()
	}

	rec := &spanRecord{
		tracer:       t,
		name:         name,
		kind:         cfg.kind,
		parentSpanID: parentSpanID,
		startTime:    startTime,
		sc: SpanContext{
			TraceID:    traceID,
			SpanID:     spanID,
			Flags:      flags,
			TraceState: parent.TraceState,
			Remote:     false,
		},
	}
	if len(cfg.attrs) > 0 {
		rec.attrs = append(make([]Attribute, 0, len(cfg.attrs)), cfg.attrs...)
	}

	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, activeSpanKey{}, rec), Span{rec: rec}
}

func (t *Tracer) nextTraceID() TraceID {
	rng := t.rngPool.Get().(*rand.ChaCha8)
	var id TraceID
	for id.IsZero() {
		binary.LittleEndian.PutUint64(id[0:8], rng.Uint64())
		binary.LittleEndian.PutUint64(id[8:16], rng.Uint64())
	}
	t.rngPool.Put(rng)
	return id
}

func (t *Tracer) nextSpanID() SpanID {
	rng := t.rngPool.Get().(*rand.ChaCha8)
	var id SpanID
	for id.IsZero() {
		binary.LittleEndian.PutUint64(id[0:8], rng.Uint64())
	}
	t.rngPool.Put(rng)
	return id
}

type spanRecord struct {
	tracer       *Tracer
	name         string
	kind         SpanKind
	sc           SpanContext
	parentSpanID SpanID
	startTime    time.Time

	mu            sync.Mutex
	ended         bool
	endTime       time.Time
	attrs         []Attribute
	events        []Event
	statusCode    StatusCode
	statusMessage string
}

// Span represents an active or non-recording OpenTelemetry span. The zero
// value is a valid, safe, zero-allocation noop Span.
type Span struct {
	rec *spanRecord
}

// IsRecording reports whether the span is actively recording telemetry.
func (s Span) IsRecording() bool {
	if s.rec == nil {
		return false
	}
	s.rec.mu.Lock()
	recording := !s.rec.ended
	s.rec.mu.Unlock()
	return recording
}

// SpanContext returns the span's SpanContext, or an invalid zero SpanContext
// for a noop span.
func (s Span) SpanContext() SpanContext {
	if s.rec == nil {
		return SpanContext{}
	}
	return s.rec.sc
}

// SetAttribute records a key-value attribute on the span. If the span is
// non-recording or ended, SetAttribute is a zero-allocation no-op.
func (s Span) SetAttribute(k string, v any) {
	if s.rec == nil || k == "" {
		return
	}
	attr := attributeFromAny(k, v)
	s.rec.mu.Lock()
	if !s.rec.ended {
		s.rec.setAttrLocked(attr)
	}
	s.rec.mu.Unlock()
}

// SetAttributes records multiple typed attributes on the span.
func (s Span) SetAttributes(attrs ...Attribute) {
	if s.rec == nil || len(attrs) == 0 {
		return
	}
	s.rec.mu.Lock()
	if !s.rec.ended {
		for _, a := range attrs {
			if a.Key != "" {
				s.rec.setAttrLocked(a)
			}
		}
	}
	s.rec.mu.Unlock()
}

// AddEvent appends a timestamped event with optional attributes to the span.
func (s Span) AddEvent(name string, attrs ...Attribute) {
	if s.rec == nil || name == "" {
		return
	}
	ts := s.rec.tracer.clock()
	var copied []Attribute
	if len(attrs) > 0 {
		copied = make([]Attribute, len(attrs))
		copy(copied, attrs)
	}
	s.rec.mu.Lock()
	if !s.rec.ended {
		s.rec.events = append(s.rec.events, Event{
			Name:       name,
			Timestamp:  ts,
			Attributes: copied,
		})
	}
	s.rec.mu.Unlock()
}

// RecordError records err as an OpenTelemetry "exception" event on the span.
// Passing a nil error is a no-op.
func (s Span) RecordError(err error, attrs ...Attribute) {
	if s.rec == nil || err == nil {
		return
	}
	errType := errorTypeName(err)
	evAttrs := make([]Attribute, 0, 2+len(attrs))
	evAttrs = append(evAttrs,
		AttrString("exception.type", errType),
		AttrString("exception.message", err.Error()),
	)
	evAttrs = append(evAttrs, attrs...)
	ts := s.rec.tracer.clock()
	s.rec.mu.Lock()
	if !s.rec.ended {
		s.rec.events = append(s.rec.events, Event{
			Name:       "exception",
			Timestamp:  ts,
			Attributes: evAttrs,
		})
	}
	s.rec.mu.Unlock()
}

// SetStatus sets the span's status code and optional error description per
// OpenTelemetry semantics: StatusOK takes precedence and cannot be overwritten;
// StatusUnset is ignored.
func (s Span) SetStatus(code StatusCode, desc string) {
	if s.rec == nil || code == StatusUnset {
		return
	}
	s.rec.mu.Lock()
	if !s.rec.ended && s.rec.statusCode != StatusOK {
		s.rec.statusCode = code
		if code == StatusError {
			s.rec.statusMessage = desc
		} else {
			s.rec.statusMessage = ""
		}
	}
	s.rec.mu.Unlock()
}

// EndOption configures span completion in End.
type EndOption func(*endConfig)

type endConfig struct {
	endTime time.Time
}

// WithEndTime sets an explicit end timestamp when ending a span.
func WithEndTime(ts time.Time) EndOption {
	return func(c *endConfig) {
		c.endTime = ts
	}
}

// End finalizes the span and enqueues it to the tracer's SpanExporter if
// sampled. Calling End more than once is a safe no-op.
func (s Span) End(opts ...EndOption) {
	if s.rec == nil {
		return
	}
	var cfg endConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	endTime := cfg.endTime
	if endTime.IsZero() {
		endTime = s.rec.tracer.clock()
	}

	s.rec.mu.Lock()
	if s.rec.ended {
		s.rec.mu.Unlock()
		return
	}
	s.rec.ended = true
	s.rec.endTime = endTime

	if !s.rec.sc.IsSampled() || s.rec.tracer.exporter == nil {
		s.rec.mu.Unlock()
		return
	}

	snap := ReadOnlySpan{
		Name:          s.rec.name,
		Kind:          s.rec.kind,
		SpanContext:   s.rec.sc,
		ParentSpanID:  s.rec.parentSpanID,
		StartTime:     s.rec.startTime,
		EndTime:       s.rec.endTime,
		Attributes:    s.rec.attrs,
		Events:        s.rec.events,
		StatusCode:    s.rec.statusCode,
		StatusMessage: s.rec.statusMessage,
	}
	s.rec.mu.Unlock()

	s.rec.tracer.exporter.Enqueue(snap)
}

func (r *spanRecord) setAttrLocked(a Attribute) {
	for i := range r.attrs {
		if r.attrs[i].Key == a.Key {
			r.attrs[i] = a
			return
		}
	}
	r.attrs = append(r.attrs, a)
}

func attributeFromAny(k string, v any) Attribute {
	switch val := v.(type) {
	case string:
		return AttrString(k, val)
	case bool:
		return AttrBool(k, val)
	case int:
		return AttrInt64(k, int64(val))
	case int8:
		return AttrInt64(k, int64(val))
	case int16:
		return AttrInt64(k, int64(val))
	case int32:
		return AttrInt64(k, int64(val))
	case int64:
		return AttrInt64(k, val)
	case uint:
		return AttrInt64(k, int64(val))
	case uint8:
		return AttrInt64(k, int64(val))
	case uint16:
		return AttrInt64(k, int64(val))
	case uint32:
		return AttrInt64(k, int64(val))
	case uint64:
		return AttrInt64(k, int64(val))
	case float32:
		return AttrFloat64(k, float64(val))
	case float64:
		return AttrFloat64(k, val)
	case time.Duration:
		return AttrInt64(k, val.Nanoseconds())
	case fmt.Stringer:
		return AttrString(k, val.String())
	case error:
		return AttrString(k, val.Error())
	default:
		return AttrString(k, fmt.Sprint(v))
	}
}

func errorTypeName(err error) string {
	var typed interface{ ErrorType() string }
	if errors.As(err, &typed) {
		if name := typed.ErrorType(); name != "" {
			return name
		}
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "context.Canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "context.DeadlineExceeded"
	case errors.Is(err, io.EOF):
		return "io.EOF"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "io.ErrUnexpectedEOF"
	case errors.Is(err, os.ErrNotExist):
		return "os.ErrNotExist"
	case errors.Is(err, os.ErrPermission):
		return "os.ErrPermission"
	case errors.Is(err, os.ErrClosed):
		return "os.ErrClosed"
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return "net.Error"
	}
	var syscErr syscall.Errno
	if errors.As(err, &syscErr) {
		return "syscall.Errno"
	}
	switch err.(type) {
	case interface{ Unwrap() []error }:
		return "joined_error"
	case interface{ Unwrap() error }:
		return "wrapped_error"
	default:
		return "error"
	}
}
