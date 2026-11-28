package tracing

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

const (
	// DefaultOTLPEndpoint is the standard OTLP/HTTP JSON traces endpoint.
	DefaultOTLPEndpoint = "http://localhost:4318/v1/traces"

	// DefaultScopeName is the default instrumentation scope name reported in OTLP batches.
	DefaultScopeName = "github.com/thesyncim/vibedb/internal/tracing"

	// DefaultScopeVersion is the default instrumentation scope version.
	DefaultScopeVersion = "1.0.0"

	// DefaultMaxRetries is the default number of retry attempts on transient HTTP errors.
	DefaultMaxRetries = 2

	// DefaultRetryBackoff is the initial backoff before the first retry attempt.
	DefaultRetryBackoff = 100 * time.Millisecond

	maxRetryBackoff = 30 * time.Second
)

// ErrExporterShutdown is returned when ExportSpans is called after Shutdown.
var ErrExporterShutdown = errors.New("tracing: exporter is shut down")

// Resource describes the entity producing telemetry (e.g., service.name).
type Resource struct {
	ServiceName string
	Attributes  []Attr
}

// Scope identifies the instrumentation library emitting spans.
type Scope struct {
	Name    string
	Version string
}

// OTLPExporterConfig configures an OTLPExporter.
type OTLPExporterConfig struct {
	Endpoint     string
	Headers      map[string]string
	Gzip         bool
	Timeout      time.Duration
	MaxRetries   int
	RetryBackoff time.Duration
	Transport    http.RoundTripper
	Resource     Resource
	Scope        Scope
}

// OTLPExporter exports SpanData batches as OpenTelemetry OTLP/HTTP JSON (v1/traces)
// with zero encoding/json and zero external OpenTelemetry dependencies.
type OTLPExporter struct {
	endpoint     string
	headers      [][2]string
	gzipEnabled  bool
	timeout      time.Duration
	maxRetries   int
	retryBackoff time.Duration
	client       *http.Client
	resource     Resource
	scope        Scope

	bufPool  sync.Pool
	gzipPool sync.Pool
	closed   atomic.Bool
}

// NewOTLPExporter creates a new OTLP/HTTP JSON SpanExporter.
func NewOTLPExporter(cfg OTLPExporterConfig) *OTLPExporter {
	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = DefaultOTLPEndpoint
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultExportTimeout
	}
	maxRetries := cfg.MaxRetries
	if maxRetries == 0 {
		maxRetries = DefaultMaxRetries
	} else if maxRetries < 0 {
		maxRetries = 0
	}
	retryBackoff := cfg.RetryBackoff
	if retryBackoff <= 0 {
		retryBackoff = DefaultRetryBackoff
	}
	transport := cfg.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}

	var headers [][2]string
	if len(cfg.Headers) > 0 {
		headers = make([][2]string, 0, len(cfg.Headers))
		for k, v := range cfg.Headers {
			headers = append(headers, [2]string{k, v})
		}
	}

	res := Resource{
		ServiceName: cfg.Resource.ServiceName,
	}
	if len(cfg.Resource.Attributes) > 0 {
		res.Attributes = append([]Attr(nil), cfg.Resource.Attributes...)
	}

	scope := cfg.Scope
	if scope.Name == "" {
		scope.Name = DefaultScopeName
	}
	if scope.Version == "" {
		scope.Version = DefaultScopeVersion
	}

	e := &OTLPExporter{
		endpoint:     endpoint,
		headers:      headers,
		gzipEnabled:  cfg.Gzip,
		timeout:      timeout,
		maxRetries:   maxRetries,
		retryBackoff: retryBackoff,
		client:       &http.Client{Transport: transport},
		resource:     res,
		scope:        scope,
	}
	e.bufPool.New = func() any {
		b := make([]byte, 0, 8192)
		return &b
	}
	e.gzipPool.New = func() any {
		return gzip.NewWriter(io.Discard)
	}
	return e
}

// ExportSpans encodes spans into OTLP/HTTP JSON and POSTs them to the configured endpoint.
func (e *OTLPExporter) ExportSpans(ctx context.Context, spans []SpanData) error {
	if len(spans) == 0 {
		return nil
	}
	if e.closed.Load() {
		return ErrExporterShutdown
	}
	if ctx == nil {
		ctx = context.Background()
	}

	rawPtr := e.bufPool.Get().(*[]byte)
	raw := AppendOTLPBatch((*rawPtr)[:0], e.resource, e.scope, spans)
	defer func() {
		// Avoid retaining huge buffers indefinitely.
		if cap(raw) <= 1<<20 {
			*rawPtr = raw[:0]
			e.bufPool.Put(rawPtr)
		}
	}()

	payload := raw
	var gzBuf bytes.Buffer
	if e.gzipEnabled {
		gz := e.gzipPool.Get().(*gzip.Writer)
		gz.Reset(&gzBuf)
		_, writeErr := gz.Write(raw)
		closeErr := gz.Close()
		gz.Reset(io.Discard)
		e.gzipPool.Put(gz)
		if writeErr != nil {
			return fmt.Errorf("tracing: gzip write: %w", writeErr)
		}
		if closeErr != nil {
			return fmt.Errorf("tracing: gzip close: %w", closeErr)
		}
		payload = gzBuf.Bytes()
	}

	var lastErr error
	delay := e.retryBackoff
	if delay > maxRetryBackoff {
		delay = maxRetryBackoff
	}
	for attempt := 0; attempt <= e.maxRetries; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			if delay < maxRetryBackoff {
				if delay > maxRetryBackoff/2 {
					delay = maxRetryBackoff
				} else {
					delay *= 2
				}
			}
		}

		retryable, err := e.sendOnce(ctx, payload)
		if err == nil {
			return nil
		}
		lastErr = err
		if !retryable || ctx.Err() != nil {
			return lastErr
		}
	}
	return lastErr
}

func (e *OTLPExporter) sendOnce(parentCtx context.Context, payload []byte) (retryable bool, err error) {
	reqCtx, cancel := context.WithTimeout(parentCtx, e.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, e.endpoint, bytes.NewReader(payload))
	if err != nil {
		return false, fmt.Errorf("tracing: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if e.gzipEnabled {
		req.Header.Set("Content-Encoding", "gzip")
	}
	for _, kv := range e.headers {
		req.Header.Set(kv[0], kv[1])
	}

	resp, err := e.client.Do(req)
	if err != nil {
		if parentCtx.Err() != nil {
			return false, parentCtx.Err()
		}
		return true, fmt.Errorf("tracing: http post: %w", err)
	}
	if resp.Body != nil {
		defer func() {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
		}()
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return false, nil
	}
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		return true, fmt.Errorf("tracing: otlp http status %d", resp.StatusCode)
	}
	return false, fmt.Errorf("tracing: otlp http status %d", resp.StatusCode)
}

// Shutdown marks the exporter closed.
func (e *OTLPExporter) Shutdown(context.Context) error {
	e.closed.Store(true)
	return nil
}

// AppendOTLPBatch appends an OpenTelemetry OTLP/HTTP JSON ExportTraceServiceRequest
// encoding of spans directly to dst without using encoding/json or unsafe.
func AppendOTLPBatch(dst []byte, resource Resource, scope Scope, spans []SpanData) []byte {
	dst = append(dst, `{"resourceSpans":[{"resource":{"attributes":[`...)
	attrWritten := false
	if resource.ServiceName != "" {
		dst = appendOTLPAttr(dst, StringAttr("service.name", resource.ServiceName))
		attrWritten = true
	}
	for _, a := range resource.Attributes {
		if a.Key == "" || a.Kind == AttrInvalid {
			continue
		}
		if resource.ServiceName != "" && a.Key == "service.name" {
			continue
		}
		if attrWritten {
			dst = append(dst, ',')
		}
		dst = appendOTLPAttr(dst, a)
		attrWritten = true
	}
	dst = append(dst, `]},"scopeSpans":[{"scope":{"name":`...)
	scopeName := scope.Name
	if scopeName == "" {
		scopeName = DefaultScopeName
	}
	dst = appendJSONString(dst, scopeName)
	if scope.Version != "" {
		dst = append(dst, `,"version":`...)
		dst = appendJSONString(dst, scope.Version)
	}
	dst = append(dst, `},"spans":[`...)

	for i := range spans {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendOTLPSpan(dst, &spans[i])
	}

	dst = append(dst, `]}]}]}`...)
	return dst
}

func appendOTLPSpan(dst []byte, s *SpanData) []byte {
	dst = append(dst, `{"traceId":"`...)
	dst = s.Context.TraceID.AppendHex(dst)
	dst = append(dst, `","spanId":"`...)
	dst = s.Context.SpanID.AppendHex(dst)
	dst = append(dst, '"')

	if s.ParentSpanID.IsValid() {
		dst = append(dst, `,"parentSpanId":"`...)
		dst = s.ParentSpanID.AppendHex(dst)
		dst = append(dst, '"')
	}

	dst = append(dst, `,"name":`...)
	dst = appendJSONString(dst, s.Name)

	kind := s.Kind
	if kind == SpanKindUnspecified {
		kind = SpanKindInternal
	}
	dst = append(dst, `,"kind":`...)
	dst = strconv.AppendUint(dst, uint64(kind), 10)

	dst = append(dst, `,"startTimeUnixNano":"`...)
	dst = strconv.AppendUint(dst, clampNonNegativeNano(s.StartTimeUnixNano), 10)
	dst = append(dst, `","endTimeUnixNano":"`...)
	dst = strconv.AppendUint(dst, clampNonNegativeNano(s.EndTimeUnixNano), 10)
	dst = append(dst, '"')

	if s.AttrCount > 0 {
		dst = append(dst, `,"attributes":[`...)
		for i := uint8(0); i < s.AttrCount && i < MaxInlineAttrs; i++ {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendOTLPAttr(dst, s.Attrs[i])
		}
		dst = append(dst, ']')
	}

	if s.DroppedAttrs > 0 {
		dst = append(dst, `,"droppedAttributesCount":`...)
		dst = strconv.AppendUint(dst, uint64(s.DroppedAttrs), 10)
	}

	dst = append(dst, `,"status":{"code":`...)
	dst = strconv.AppendUint(dst, uint64(s.StatusCode), 10)
	if s.StatusMessage != "" {
		dst = append(dst, `,"message":`...)
		dst = appendJSONString(dst, s.StatusMessage)
	}
	dst = append(dst, `}}`...)
	return dst
}

func clampNonNegativeNano(ns int64) uint64 {
	if ns < 0 {
		return 0
	}
	return uint64(ns)
}

func appendOTLPAttr(dst []byte, a Attr) []byte {
	dst = append(dst, `{"key":`...)
	dst = appendJSONString(dst, a.Key)
	dst = append(dst, `,"value":{`...)
	switch a.Kind {
	case AttrString:
		dst = append(dst, `"stringValue":`...)
		dst = appendJSONString(dst, a.Str)
	case AttrInt64:
		dst = append(dst, `"intValue":"`...)
		dst = strconv.AppendInt(dst, a.Int64Value(), 10)
		dst = append(dst, '"')
	case AttrUint64:
		v := a.Uint64Value()
		if v <= math.MaxInt64 {
			dst = append(dst, `"intValue":"`...)
		} else {
			// OTLP AnyValue.int_value is proto3 int64; encode values > MaxInt64
			// losslessly as stringValue so strict proto3 JSON receivers accept them.
			dst = append(dst, `"stringValue":"`...)
		}
		dst = strconv.AppendUint(dst, v, 10)
		dst = append(dst, '"')
	case AttrFloat64:
		f := a.Float64Value()
		switch {
		case math.IsNaN(f):
			dst = append(dst, `"doubleValue":"NaN"`...)
		case math.IsInf(f, 1):
			dst = append(dst, `"doubleValue":"Infinity"`...)
		case math.IsInf(f, -1):
			dst = append(dst, `"doubleValue":"-Infinity"`...)
		default:
			dst = append(dst, `"doubleValue":`...)
			dst = strconv.AppendFloat(dst, f, 'g', -1, 64)
		}
	case AttrBool:
		dst = append(dst, `"boolValue":`...)
		if a.BoolValue() {
			dst = append(dst, "true"...)
		} else {
			dst = append(dst, "false"...)
		}
	default:
		dst = append(dst, `"stringValue":""`...)
	}
	dst = append(dst, `}}`...)
	return dst
}

// appendJSONString appends s as a valid RFC 8259 JSON string literal to dst.
// Invalid UTF-8 sequences are replaced with \ufffd so output is always valid UTF-8 JSON.
func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' {
				i++
				continue
			}
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			switch b {
			case '"':
				dst = append(dst, `\"`...)
			case '\\':
				dst = append(dst, `\\`...)
			case '\b':
				dst = append(dst, `\b`...)
			case '\f':
				dst = append(dst, `\f`...)
			case '\n':
				dst = append(dst, `\n`...)
			case '\r':
				dst = append(dst, `\r`...)
			case '\t':
				dst = append(dst, `\t`...)
			default:
				dst = append(dst, `\u00`...)
				dst = append(dst, hexTable[b>>4], hexTable[b&0x0f])
			}
			i++
			start = i
			continue
		}

		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\ufffd`...)
			i++
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	dst = append(dst, '"')
	return dst
}
