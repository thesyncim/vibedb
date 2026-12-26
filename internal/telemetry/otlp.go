package telemetry

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

const (
	// DefaultOTLPMaxQueueSize is the default bounded ring-buffer capacity.
	DefaultOTLPMaxQueueSize = 4096
	// DefaultOTLPBatchSize is the default span batch size per HTTP POST.
	DefaultOTLPBatchSize = 256
	// DefaultOTLPFlushInterval is the default background batch flush interval.
	DefaultOTLPFlushInterval = 2 * time.Second
	// DefaultOTLPExportTimeout is the default per-request HTTP timeout.
	DefaultOTLPExportTimeout = 5 * time.Second
	// DefaultScopeName is the OpenTelemetry instrumentation scope name.
	DefaultScopeName = "github.com/thesyncim/vibedb/internal/telemetry"
	// DefaultScopeVersion is the OpenTelemetry instrumentation scope version.
	DefaultScopeVersion = "1.0.0"

	envOTLPTracesEndpoint = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"
	envOTLPEndpoint       = "OTEL_EXPORTER_OTLP_ENDPOINT"
	envOTLPHeaders        = "OTEL_EXPORTER_OTLP_HEADERS"
)

// DropPolicy controls ring-buffer eviction when the export queue is full.
type DropPolicy uint8

const (
	// DropNewest drops the newly enqueued span when the ring buffer is full.
	DropNewest DropPolicy = iota
	// DropOldest overwrites the oldest queued span when the ring buffer is full.
	DropOldest
)

// OTLPConfig configures the async batched OTLP/HTTP JSON exporter.
type OTLPConfig struct {
	// Endpoint is the full OTLP/HTTP traces URL (e.g. http://collector:4318/v1/traces).
	// When empty, ResolvedEndpoint consults OTEL_EXPORTER_OTLP_TRACES_ENDPOINT
	// and then OTEL_EXPORTER_OTLP_ENDPOINT + "/v1/traces".
	Endpoint string

	// Headers contains optional static HTTP headers sent on every export POST.
	Headers map[string]string

	ServiceName        string
	ServiceVersion     string
	ResourceAttributes []Attribute
	ScopeName          string
	ScopeVersion       string

	MaxQueueSize  int
	BatchSize     int
	FlushInterval time.Duration
	ExportTimeout time.Duration
	DropPolicy    DropPolicy

	HTTPClient *http.Client
	TLSConfig  *tls.Config
}

// ExporterStats is a point-in-time snapshot of OTLPExporter health counters.
type ExporterStats struct {
	Enqueued     uint64
	Exported     uint64
	Dropped      uint64
	ExportErrors uint64
	QueueLen     int
	QueueCap     int
}

// ResolveOTLPEndpoint resolves the OTLP traces endpoint from an explicit value
// or standard OpenTelemetry environment variables.
func ResolveOTLPEndpoint(explicit string) string {
	if ep := strings.TrimSpace(explicit); ep != "" {
		return ep
	}
	if ep := strings.TrimSpace(os.Getenv(envOTLPTracesEndpoint)); ep != "" {
		return ep
	}
	if base := strings.TrimSpace(os.Getenv(envOTLPEndpoint)); base != "" {
		base = strings.TrimRight(base, "/")
		if strings.HasSuffix(base, "/v1/traces") {
			return base
		}
		return base + "/v1/traces"
	}
	return ""
}

type otlpHeader struct {
	key   string
	value string
}

// OTLPExporter asynchronously batches spans in a fixed-capacity ring buffer
// and POSTs OpenTelemetry OTLP v1 ExportTraceServiceRequest JSON payloads.
// Enqueue never blocks on network I/O and never allocates unbounded memory.
type OTLPExporter struct {
	endpoint      string
	headers       []otlpHeader
	resourceAttrs []Attribute
	scopeName     string
	scopeVersion  string
	batchSize     int
	flushInterval time.Duration
	exportTimeout time.Duration
	dropPolicy    DropPolicy
	client        *http.Client

	mu       sync.Mutex
	ring     []ReadOnlySpan
	head     int
	count    int
	closed   bool
	shutdown bool

	wakeCh  chan struct{}
	flushCh chan flushRequest
	stopCh  chan context.Context
	doneCh  chan struct{}

	enqueued     atomic.Uint64
	exported     atomic.Uint64
	droppedSpans atomic.Uint64
	exportErrors atomic.Uint64
}

// NewOTLPExporter creates and starts an asynchronous OTLP/HTTP JSON exporter.
func NewOTLPExporter(cfg OTLPConfig) (*OTLPExporter, error) {
	endpoint := ResolveOTLPEndpoint(cfg.Endpoint)
	if endpoint == "" {
		return nil, errors.New("telemetry: OTLP traces endpoint is empty")
	}

	maxQueue := cfg.MaxQueueSize
	if maxQueue <= 0 {
		maxQueue = DefaultOTLPMaxQueueSize
	}
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = DefaultOTLPBatchSize
	}
	if batchSize > maxQueue {
		batchSize = maxQueue
	}
	flushInterval := cfg.FlushInterval
	if flushInterval <= 0 {
		flushInterval = DefaultOTLPFlushInterval
	}
	exportTimeout := cfg.ExportTimeout
	if exportTimeout <= 0 {
		exportTimeout = DefaultOTLPExportTimeout
	}
	scopeName := cfg.ScopeName
	if scopeName == "" {
		scopeName = DefaultScopeName
	}
	scopeVersion := cfg.ScopeVersion
	if scopeVersion == "" {
		scopeVersion = DefaultScopeVersion
	}

	client := cfg.HTTPClient
	if client == nil {
		var tlsCfg *tls.Config
		if cfg.TLSConfig != nil {
			tlsCfg = cfg.TLSConfig.Clone()
		}
		tr := &http.Transport{
			MaxIdleConns:        16,
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     30 * time.Second,
			TLSClientConfig:     tlsCfg,
		}
		client = &http.Client{Transport: tr}
	}

	var headerIdx bytemap.Table[uint32]
	headers := appendEnvHeaders(nil, &headerIdx, os.Getenv(envOTLPHeaders))
	for k, v := range cfg.Headers {
		headers = upsertOTLPHeader(headers, &headerIdx, k, v)
	}

	resAttrs := buildResourceAttributes(cfg.ServiceName, cfg.ServiceVersion, cfg.ResourceAttributes)

	exp := &OTLPExporter{
		endpoint:      endpoint,
		headers:       headers,
		resourceAttrs: resAttrs,
		scopeName:     scopeName,
		scopeVersion:  scopeVersion,
		batchSize:     batchSize,
		flushInterval: flushInterval,
		exportTimeout: exportTimeout,
		dropPolicy:    cfg.DropPolicy,
		client:        client,
		ring:          make([]ReadOnlySpan, maxQueue),
		wakeCh:        make(chan struct{}, 1),
		flushCh:       make(chan flushRequest, 1),
		stopCh:        make(chan context.Context, 1),
		doneCh:        make(chan struct{}),
	}
	go exp.run()
	return exp, nil
}

// Endpoint returns the resolved OTLP/HTTP traces URL.
func (e *OTLPExporter) Endpoint() string {
	if e == nil {
		return ""
	}
	return e.endpoint
}

// Enqueue appends span to the bounded ring buffer without blocking.
// Returns true if queued, or false if dropped (or exporter closed).
func (e *OTLPExporter) Enqueue(span ReadOnlySpan) bool {
	if e == nil {
		return false
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		e.droppedSpans.Add(1)
		return false
	}
	capLen := len(e.ring)
	if e.count == capLen {
		e.droppedSpans.Add(1)
		if e.dropPolicy == DropNewest {
			e.mu.Unlock()
			return false
		}
		// DropOldest: overwrite oldest slot and advance head.
		e.ring[e.head] = span
		e.head = (e.head + 1) % capLen
		e.enqueued.Add(1)
		shouldWake := e.count >= e.batchSize
		e.mu.Unlock()
		if shouldWake {
			e.signalWake()
		}
		return true
	}

	tail := (e.head + e.count) % capLen
	e.ring[tail] = span
	e.count++
	e.enqueued.Add(1)
	shouldWake := e.count >= e.batchSize
	e.mu.Unlock()

	if shouldWake {
		e.signalWake()
	}
	return true
}

func (e *OTLPExporter) signalWake() {
	select {
	case e.wakeCh <- struct{}{}:
	default:
	}
}

// DroppedSpans returns the cumulative number of spans dropped due to a full
// buffer or closed exporter.
func (e *OTLPExporter) DroppedSpans() uint64 {
	if e == nil {
		return 0
	}
	return e.droppedSpans.Load()
}

// ExportedSpans returns the cumulative number of spans successfully delivered.
func (e *OTLPExporter) ExportedSpans() uint64 {
	if e == nil {
		return 0
	}
	return e.exported.Load()
}

// ExportErrors returns the cumulative number of failed OTLP HTTP batch exports.
func (e *OTLPExporter) ExportErrors() uint64 {
	if e == nil {
		return 0
	}
	return e.exportErrors.Load()
}

// Stats returns a point-in-time snapshot of exporter counters and queue depth.
func (e *OTLPExporter) Stats() ExporterStats {
	if e == nil {
		return ExporterStats{}
	}
	e.mu.Lock()
	qLen := e.count
	qCap := len(e.ring)
	e.mu.Unlock()
	return ExporterStats{
		Enqueued:     e.enqueued.Load(),
		Exported:     e.exported.Load(),
		Dropped:      e.droppedSpans.Load(),
		ExportErrors: e.exportErrors.Load(),
		QueueLen:     qLen,
		QueueCap:     qCap,
	}
}

type flushRequest struct {
	ctx   context.Context
	reply chan error
}

// ForceFlush synchronously drains currently buffered spans until empty or ctx
// expires.
func (e *OTLPExporter) ForceFlush(ctx context.Context) error {
	if e == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	req := flushRequest{ctx: ctx, reply: make(chan error, 1)}
	select {
	case e.flushCh <- req:
	case <-e.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-req.reply:
		return err
	case <-e.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown stops accepting new spans, flushes remaining buffered spans within
// ctx, and waits for the background export goroutine to terminate.
func (e *OTLPExporter) Shutdown(ctx context.Context) error {
	if e == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	e.mu.Lock()
	already := e.shutdown
	e.closed = true
	e.shutdown = true
	e.mu.Unlock()

	if !already {
		e.stopCh <- ctx
	}
	select {
	case <-e.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *OTLPExporter) run() {
	defer close(e.doneCh)
	ticker := time.NewTicker(e.flushInterval)
	defer ticker.Stop()

	batch := make([]ReadOnlySpan, 0, e.batchSize)

	drainAll := func(ctx context.Context) error {
		var firstErr error
		for {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			batch = e.dequeueBatch(batch[:0], e.batchSize)
			if len(batch) == 0 {
				return firstErr
			}
			if err := e.exportBatch(ctx, batch); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}

	for {
		select {
		case <-e.wakeCh:
			for {
				batch = e.dequeueBatch(batch[:0], e.batchSize)
				if len(batch) == 0 {
					break
				}
				_ = e.exportBatch(context.Background(), batch)
				if e.queueLen() < e.batchSize {
					break
				}
			}
		case <-ticker.C:
			_ = drainAll(context.Background())
		case req := <-e.flushCh:
			req.reply <- drainAll(req.ctx)
		case shutCtx := <-e.stopCh:
			if _, hasDeadline := shutCtx.Deadline(); !hasDeadline {
				var cancel context.CancelFunc
				shutCtx, cancel = context.WithTimeout(shutCtx, e.exportTimeout)
				defer cancel()
			}
			_ = drainAll(shutCtx)
			return
		}
	}
}

func (e *OTLPExporter) queueLen() int {
	e.mu.Lock()
	n := e.count
	e.mu.Unlock()
	return n
}

func (e *OTLPExporter) dequeueBatch(dst []ReadOnlySpan, maxN int) []ReadOnlySpan {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := min(e.count, maxN)
	capLen := len(e.ring)
	for i := 0; i < n; i++ {
		dst = append(dst, e.ring[e.head])
		e.ring[e.head] = ReadOnlySpan{} // release slice references for GC
		e.head = (e.head + 1) % capLen
	}
	e.count -= n
	return dst
}

func (e *OTLPExporter) exportBatch(parentCtx context.Context, spans []ReadOnlySpan) error {
	payload, err := EncodeOTLPTraceRequest(e.resourceAttrs, e.scopeName, e.scopeVersion, spans)
	if err != nil {
		e.exportErrors.Add(1)
		return err
	}

	ctx, cancel := context.WithTimeout(parentCtx, e.exportTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(payload))
	if err != nil {
		e.exportErrors.Add(1)
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for _, h := range e.headers {
		req.Header.Set(h.key, h.value)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		e.exportErrors.Add(1)
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		e.exportErrors.Add(1)
		return fmt.Errorf("telemetry: OTLP collector returned HTTP %d", resp.StatusCode)
	}
	e.exported.Add(uint64(len(spans)))
	return nil
}

// OTLP v1 ExportTraceServiceRequest JSON wire types (spec-compliant ProtoJSON).

type otlpExportTraceServiceRequest struct {
	ResourceSpans []otlpResourceSpans `json:"resourceSpans"`
}

type otlpResourceSpans struct {
	Resource   otlpResource     `json:"resource"`
	ScopeSpans []otlpScopeSpans `json:"scopeSpans"`
}

type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes,omitempty"`
}

type otlpScopeSpans struct {
	Scope otlpInstrumentationScope `json:"scope"`
	Spans []otlpSpan               `json:"spans"`
}

type otlpInstrumentationScope struct {
	Name    string `json:"name"`
	Version string `json:"version,omitempty"`
}

type otlpSpan struct {
	TraceID           string         `json:"traceId"`
	SpanID            string         `json:"spanId"`
	TraceState        string         `json:"traceState,omitempty"`
	ParentSpanID      string         `json:"parentSpanId,omitempty"`
	Name              string         `json:"name"`
	Kind              int            `json:"kind"`
	StartTimeUnixNano string         `json:"startTimeUnixNano"`
	EndTimeUnixNano   string         `json:"endTimeUnixNano"`
	Attributes        []otlpKeyValue `json:"attributes,omitempty"`
	Events            []otlpEvent    `json:"events,omitempty"`
	Status            *otlpStatus    `json:"status,omitempty"`
}

type otlpEvent struct {
	TimeUnixNano string         `json:"timeUnixNano"`
	Name         string         `json:"name"`
	Attributes   []otlpKeyValue `json:"attributes,omitempty"`
}

type otlpStatus struct {
	Code    int    `json:"code"`
	Message string `json:"message,omitempty"`
}

type otlpKeyValue struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpAnyValue struct {
	StringValue *string  `json:"stringValue,omitempty"`
	BoolValue   *bool    `json:"boolValue,omitempty"`
	IntValue    *string  `json:"intValue,omitempty"`
	DoubleValue *float64 `json:"doubleValue,omitempty"`
}

// EncodeOTLPTraceRequest encodes spans into a spec-compliant OTLP v1
// ExportTraceServiceRequest JSON document.
func EncodeOTLPTraceRequest(resourceAttrs []Attribute, scopeName, scopeVersion string, spans []ReadOnlySpan) ([]byte, error) {
	otlpSpans := make([]otlpSpan, 0, len(spans))
	for _, s := range spans {
		os := otlpSpan{
			TraceID:           s.SpanContext.TraceID.String(),
			SpanID:            s.SpanContext.SpanID.String(),
			TraceState:        s.SpanContext.TraceState,
			Name:              s.Name,
			Kind:              int(s.Kind),
			StartTimeUnixNano: strconv.FormatInt(s.StartTime.UnixNano(), 10),
			EndTimeUnixNano:   strconv.FormatInt(s.EndTime.UnixNano(), 10),
			Attributes:        encodeOTLPAttrs(s.Attributes),
		}
		if !s.ParentSpanID.IsZero() {
			os.ParentSpanID = s.ParentSpanID.String()
		}
		if len(s.Events) > 0 {
			os.Events = make([]otlpEvent, 0, len(s.Events))
			for _, ev := range s.Events {
				os.Events = append(os.Events, otlpEvent{
					TimeUnixNano: strconv.FormatInt(ev.Timestamp.UnixNano(), 10),
					Name:         ev.Name,
					Attributes:   encodeOTLPAttrs(ev.Attributes),
				})
			}
		}
		if s.StatusCode != StatusUnset || s.StatusMessage != "" {
			os.Status = &otlpStatus{
				Code:    int(s.StatusCode),
				Message: s.StatusMessage,
			}
		}
		otlpSpans = append(otlpSpans, os)
	}

	req := otlpExportTraceServiceRequest{
		ResourceSpans: []otlpResourceSpans{
			{
				Resource: otlpResource{
					Attributes: encodeOTLPAttrs(resourceAttrs),
				},
				ScopeSpans: []otlpScopeSpans{
					{
						Scope: otlpInstrumentationScope{
							Name:    scopeName,
							Version: scopeVersion,
						},
						Spans: otlpSpans,
					},
				},
			},
		},
	}
	return json.Marshal(req)
}

func encodeOTLPAttrs(attrs []Attribute) []otlpKeyValue {
	if len(attrs) == 0 {
		return nil
	}
	out := make([]otlpKeyValue, 0, len(attrs))
	for _, a := range attrs {
		var val otlpAnyValue
		switch a.Type {
		case AttrTypeString:
			v := a.StrVal
			val.StringValue = &v
		case AttrTypeBool:
			v := a.BoolVal
			val.BoolValue = &v
		case AttrTypeInt64:
			v := strconv.FormatInt(a.IntVal, 10)
			val.IntValue = &v
		case AttrTypeFloat64:
			v := a.FloatVal
			val.DoubleValue = &v
		default:
			v := a.StrVal
			val.StringValue = &v
		}
		out = append(out, otlpKeyValue{Key: a.Key, Value: val})
	}
	return out
}

func buildResourceAttributes(serviceName, serviceVersion string, extra []Attribute) []Attribute {
	out := make([]Attribute, 0, len(extra)+2)
	hasServiceName := false
	hasServiceVersion := false
	for _, a := range extra {
		if a.Key == "service.name" {
			hasServiceName = true
		}
		if a.Key == "service.version" {
			hasServiceVersion = true
		}
		out = append(out, a)
	}
	if !hasServiceName && serviceName != "" {
		out = append(out, AttrString("service.name", serviceName))
	}
	if !hasServiceVersion && serviceVersion != "" {
		out = append(out, AttrString("service.version", serviceVersion))
	}
	return out
}

func upsertOTLPHeader(dst []otlpHeader, idx *bytemap.Table[uint32], key, value string) []otlpHeader {
	if slot, ok := idx.GetString(key); ok {
		dst[slot].value = value
		return dst
	}
	idx.PutString(key, uint32(len(dst)))
	return append(dst, otlpHeader{key: key, value: value})
}

func appendEnvHeaders(dst []otlpHeader, idx *bytemap.Table[uint32], raw string) []otlpHeader {
	if strings.TrimSpace(raw) == "" {
		return dst
	}
	for _, pair := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k != "" {
			dst = upsertOTLPHeader(dst, idx, k, v)
		}
	}
	return dst
}

// InMemoryExporter is a thread-safe bounded in-memory SpanExporter useful for
// tests and local diagnostics.
type InMemoryExporter struct {
	mu      sync.Mutex
	maxLen  int
	spans   []ReadOnlySpan
	dropped atomic.Uint64
}

// NewInMemoryExporter creates an InMemoryExporter retaining up to maxLen spans
// (0 means unbounded, intended for tests).
func NewInMemoryExporter(maxLen int) *InMemoryExporter {
	return &InMemoryExporter{maxLen: maxLen}
}

func (e *InMemoryExporter) Enqueue(span ReadOnlySpan) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.maxLen > 0 && len(e.spans) >= e.maxLen {
		e.dropped.Add(1)
		return false
	}
	e.spans = append(e.spans, span)
	return true
}

func (e *InMemoryExporter) Spans() []ReadOnlySpan {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]ReadOnlySpan, len(e.spans))
	copy(out, e.spans)
	return out
}

func (e *InMemoryExporter) Reset() {
	e.mu.Lock()
	e.spans = e.spans[:0]
	e.mu.Unlock()
}

func (e *InMemoryExporter) Shutdown(context.Context) error { return nil }

func (e *InMemoryExporter) DroppedSpans() uint64 { return e.dropped.Load() }
