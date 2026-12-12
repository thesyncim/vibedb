package telemetry

import (
	"net/http"
)

type statusCapturingWriter struct {
	http.ResponseWriter
	statusCode  int
	wroteHeader bool
}

func (w *statusCapturingWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.statusCode = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusCapturingWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.statusCode = http.StatusOK
		w.wroteHeader = true
	}
	return w.ResponseWriter.Write(p)
}

func (w *statusCapturingWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// HTTPMiddleware wraps an http.Handler with incoming W3C Trace Context
// extraction and server-side span recording. When tracer is nil or disabled,
// the middleware adds no allocations on the request path.
func HTTPMiddleware(tracer *Tracer, spanName func(*http.Request) string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !tracer.Enabled() {
				next.ServeHTTP(w, r)
				return
			}
			ctx := ExtractHTTP(r.Context(), r.Header)
			name := ""
			if spanName != nil {
				name = spanName(r)
			}
			if name == "" {
				name = r.Method + " " + r.URL.Path
			}
			ctx, span := tracer.StartSpan(ctx, name,
				WithSpanKind(SpanKindServer),
				WithAttributes(
					AttrString("http.request.method", r.Method),
					AttrString("url.path", r.URL.Path),
				),
			)
			sw := &statusCapturingWriter{ResponseWriter: w, statusCode: http.StatusOK}
			defer func() {
				span.SetAttribute("http.response.status_code", sw.statusCode)
				if sw.statusCode >= 500 {
					span.SetStatus(StatusError, http.StatusText(sw.statusCode))
				}
				span.End()
			}()
			next.ServeHTTP(sw, r.WithContext(ctx))
		})
	}
}

type tracingRoundTripper struct {
	tracer *Tracer
	base   http.RoundTripper
}

// HTTPTransport wraps base (or http.DefaultTransport when nil) so outbound HTTP
// requests start a client span and inject W3C traceparent/tracestate headers.
func HTTPTransport(tracer *Tracer, base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return &tracingRoundTripper{
		tracer: tracer,
		base:   base,
	}
}

func (rt *tracingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if !rt.tracer.Enabled() {
		return rt.base.RoundTrip(req)
	}
	name := req.Method + " " + req.URL.Path
	ctx, span := rt.tracer.StartSpan(req.Context(), name,
		WithSpanKind(SpanKindClient),
		WithAttributes(
			AttrString("http.request.method", req.Method),
			AttrString("url.full", req.URL.String()),
		),
	)
	cloned := req.Clone(ctx)
	InjectHTTP(ctx, cloned.Header)

	resp, err := rt.base.RoundTrip(cloned)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(StatusError, err.Error())
		span.End()
		return nil, err
	}
	span.SetAttribute("http.response.status_code", resp.StatusCode)
	if resp.StatusCode >= 500 {
		span.SetStatus(StatusError, http.StatusText(resp.StatusCode))
	}
	span.End()
	return resp, nil
}
