package gatewayruntime

import (
	"bytes"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/statstatements"
	"github.com/thesyncim/vibedb/internal/telemetry"
)

const (
	defaultStatStatementsLimit = 50
	maxStatStatementsLimit     = 10000
)

// DebugObservabilityConfig configures the gateway's /debug/v1/* statement,
// activity, and OpenTelemetry observability endpoints.
type DebugObservabilityConfig struct {
	NodeName          string
	Statements        *statstatements.Registry
	Activity          statstatements.ActivityProvider
	ClusterAggregator *statstatements.ClusterAggregator
	PeerGateways      []string
	HTTPClient        *http.Client
	PeerTimeout       time.Duration
	Tracer            *telemetry.Tracer
	OTLPExporter      *telemetry.OTLPExporter
}

// StatStatementsHTTPResponse is the JSON response emitted by
// GET /debug/v1/stat_statements.
type StatStatementsHTTPResponse struct {
	Node       string                         `json:"node,omitempty"`
	Cluster    bool                           `json:"cluster"`
	Sort       string                         `json:"sort"`
	Limit      int                            `json:"limit"`
	Count      int                            `json:"count"`
	Statements []statstatements.StatementStat `json:"statements"`
	NodeErrors map[string]string              `json:"node_errors,omitempty"`
}

// StatStatementsResetHTTPResponse is the JSON response emitted by
// POST /debug/v1/stat_statements/reset.
type StatStatementsResetHTTPResponse struct {
	Status     string            `json:"status"`
	Reset      bool              `json:"reset"`
	Node       string            `json:"node,omitempty"`
	Cluster    bool              `json:"cluster"`
	NodeErrors map[string]string `json:"node_errors,omitempty"`
}

// StatActivityHTTPResponse is the JSON response emitted by
// GET /debug/v1/stat_activity.
type StatActivityHTTPResponse struct {
	Node       string                         `json:"node,omitempty"`
	Cluster    bool                           `json:"cluster"`
	Count      int                            `json:"count"`
	Activity   []statstatements.ActivityEntry `json:"activity"`
	NodeErrors map[string]string              `json:"node_errors,omitempty"`
}

// NewDebugObservabilityHandler returns a self-contained HTTP handler serving:
//   - GET/HEAD /debug/v1/stat_statements (?cluster=true&sort=total_time|calls|mean_time|rows|errors|max_time&limit=50)
//   - POST     /debug/v1/stat_statements/reset (?cluster=true)
//   - GET/HEAD /debug/v1/stat_activity (?cluster=true&state=...&min_age_ms=...)
func NewDebugObservabilityHandler(cfg DebugObservabilityConfig) http.Handler {
	mux := http.NewServeMux()
	RegisterDebugObservabilityRoutes(mux, cfg)
	var handler http.Handler = mux
	if cfg.Tracer.Enabled() {
		handler = telemetry.HTTPMiddleware(cfg.Tracer, nil)(handler)
	}
	return handler
}

// NewFullObservabilityHandler composes the standard /healthz, /readyz, and
// Prometheus /metrics handler with the /debug/v1/* statement/activity endpoints
// and appends statement latency/error and OpenTelemetry export metrics to /metrics.
func NewFullObservabilityHandler(base ObservabilitySource, debug DebugObservabilityConfig) http.Handler {
	prevNodeMetrics := base.NodeMetrics
	hook := ObservabilityPrometheusHook(debug.Statements, debug.OTLPExporter)
	base.NodeMetrics = func(buf *bytes.Buffer) {
		if prevNodeMetrics != nil {
			prevNodeMetrics(buf)
		}
		hook(buf)
	}

	baseHandler := NewObservabilityHandler(base)
	mux := http.NewServeMux()
	RegisterDebugObservabilityRoutes(mux, debug)
	mux.Handle("/", baseHandler)

	var handler http.Handler = mux
	if debug.Tracer.Enabled() {
		handler = telemetry.HTTPMiddleware(debug.Tracer, nil)(handler)
	}
	return handler
}

// RegisterDebugObservabilityRoutes mounts the /debug/v1/* observability routes
// onto an existing http.ServeMux.
func RegisterDebugObservabilityRoutes(mux *http.ServeMux, cfg DebugObservabilityConfig) {
	agg := cfg.ClusterAggregator
	if agg == nil {
		agg = statstatements.NewClusterAggregator(statstatements.ClusterAggregatorConfig{
			LocalNode:       cfg.NodeName,
			LocalStatements: cfg.Statements,
			LocalActivity:   cfg.Activity,
			Peers:           cfg.PeerGateways,
			HTTPClient:      cfg.HTTPClient,
			PeerTimeout:     cfg.PeerTimeout,
		})
	}

	mux.HandleFunc("/debug/v1/stat_statements", func(w http.ResponseWriter, r *http.Request) {
		if !allowObservabilityMethod(w, r) {
			return
		}
		q := r.URL.Query()
		sortOrder, err := statstatements.ParseSortOrder(q.Get("sort"))
		if err != nil {
			writeObservabilityJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		limit := defaultStatStatementsLimit
		if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
			parsed, parseErr := strconv.Atoi(rawLimit)
			if parseErr != nil || parsed < 0 || parsed > maxStatStatementsLimit {
				writeObservabilityJSONError(w, http.StatusBadRequest, "invalid limit "+strconv.Quote(rawLimit)+" (expected 0.."+strconv.Itoa(maxStatStatementsLimit)+")")
				return
			}
			limit = parsed
		}
		clusterMode := parseBoolQuery(q.Get("cluster"))
		opts := statstatements.SnapshotOptions{
			SortBy:   sortOrder,
			Limit:    limit,
			DBName:   strings.TrimSpace(q.Get("db")),
			UserName: strings.TrimSpace(q.Get("user")),
		}

		resp := StatStatementsHTTPResponse{
			Node:    cfg.NodeName,
			Cluster: clusterMode,
			Sort:    string(sortOrder),
			Limit:   limit,
		}
		if clusterMode {
			res := agg.CollectStatements(r.Context(), opts)
			resp.Statements = res.Statements
			resp.NodeErrors = res.NodeErrors
		} else if cfg.Statements != nil {
			local := cfg.Statements.Snapshot(opts)
			if cfg.NodeName != "" {
				for i := range local {
					local[i].Nodes = []string{cfg.NodeName}
				}
			}
			resp.Statements = local
		}
		if resp.Statements == nil {
			resp.Statements = []statstatements.StatementStat{}
		}
		resp.Count = len(resp.Statements)
		writeObservabilityJSON(w, r, http.StatusOK, resp)
	})

	mux.HandleFunc("/debug/v1/stat_statements/reset", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		clusterMode := parseBoolQuery(r.URL.Query().Get("cluster"))
		resp := StatStatementsResetHTTPResponse{
			Status:  "ok",
			Reset:   true,
			Node:    cfg.NodeName,
			Cluster: clusterMode,
		}
		if clusterMode {
			resp.NodeErrors = agg.ResetCluster(r.Context())
		} else if cfg.Statements != nil {
			cfg.Statements.Reset()
		}
		writeObservabilityJSON(w, r, http.StatusOK, resp)
	})

	mux.HandleFunc("/debug/v1/stat_activity", func(w http.ResponseWriter, r *http.Request) {
		if !allowObservabilityMethod(w, r) {
			return
		}
		q := r.URL.Query()
		clusterMode := parseBoolQuery(q.Get("cluster"))
		stateFilter := strings.TrimSpace(q.Get("state"))
		var minAgeMs int64
		if rawMinAge := strings.TrimSpace(q.Get("min_age_ms")); rawMinAge != "" {
			parsed, err := strconv.ParseInt(rawMinAge, 10, 64)
			if err != nil || parsed < 0 {
				writeObservabilityJSONError(w, http.StatusBadRequest, "invalid min_age_ms "+strconv.Quote(rawMinAge))
				return
			}
			minAgeMs = parsed
		}

		resp := StatActivityHTTPResponse{
			Node:    cfg.NodeName,
			Cluster: clusterMode,
		}
		var entries []statstatements.ActivityEntry
		if clusterMode {
			res := agg.CollectActivity(r.Context())
			entries = res.Activity
			resp.NodeErrors = res.NodeErrors
		} else if cfg.Activity != nil {
			local, err := cfg.Activity.ActivitySnapshot(r.Context())
			if err != nil {
				writeObservabilityJSONError(w, http.StatusInternalServerError, err.Error())
				return
			}
			if cfg.NodeName != "" {
				for i := range local {
					if local[i].Node == "" {
						local[i].Node = cfg.NodeName
					}
				}
			}
			entries = local
		}

		if stateFilter != "" || minAgeMs > 0 {
			filtered := make([]statstatements.ActivityEntry, 0, len(entries))
			for _, e := range entries {
				if stateFilter != "" && !strings.EqualFold(e.State, stateFilter) {
					continue
				}
				if minAgeMs > 0 && e.TxAgeMs < minAgeMs && e.QueryAgeMs < minAgeMs {
					continue
				}
				filtered = append(filtered, e)
			}
			entries = filtered
		}
		if entries == nil {
			entries = []statstatements.ActivityEntry{}
		}
		resp.Activity = entries
		resp.Count = len(entries)
		writeObservabilityJSON(w, r, http.StatusOK, resp)
	})
}

// ObservabilityPrometheusHook returns a callback compatible with
// ObservabilitySource.NodeMetrics that exports statement latency/error counters
// and OpenTelemetry span export/drop metrics in Prometheus v0.0.4 text format.
func ObservabilityPrometheusHook(reg *statstatements.Registry, exporter *telemetry.OTLPExporter) func(*bytes.Buffer) {
	return func(buf *bytes.Buffer) {
		WriteObservabilityPrometheusMetrics(buf, reg, exporter)
	}
}

// WriteObservabilityPrometheusMetrics appends statement registry summary
// counters/histograms and OTel exporter drop/delivery counters to buf in
// Prometheus exposition format (v0.0.4).
func WriteObservabilityPrometheusMetrics(buf *bytes.Buffer, reg *statstatements.Registry, exporter *telemetry.OTLPExporter) {
	if buf == nil {
		return
	}
	if reg != nil {
		s := reg.SummarySnapshot()
		promUint(buf, "vibedb_stat_statements_tracked", "gauge", "Distinct normalized SQL fingerprints currently retained in the statement stats registry.", uint64(s.Tracked))
		promUint(buf, "vibedb_stat_statements_evictions_total", "counter", "Total statement fingerprints evicted via LRU when the registry reached capacity.", s.Evictions)
		promUint(buf, "vibedb_stat_statements_calls_total", "counter", "Total SQL executions recorded in stat_statements.", s.CallsTotal)
		promUint(buf, "vibedb_stat_statements_errors_total", "counter", "Total failed SQL executions recorded in stat_statements.", s.ErrorsTotal)
		promUint(buf, "vibedb_stat_statements_rows_total", "counter", "Total rows returned or affected across recorded SQL statements.", uint64(s.RowsTotal))
		promFloat(buf, "vibedb_stat_statements_exec_seconds_total", "counter", "Cumulative SQL execution duration in seconds.", float64(s.ExecTimeNsTotal)/1e9, -1)
		promHistogram(buf, "vibedb_stat_statements_exec_duration_seconds", "Histogram of SQL statement execution durations in seconds.",
			statstatements.LatencyBucketBoundsUS[:], s.LatencyBuckets[:], s.LatencySumUS, s.LatencyCount)
	}
	if exporter != nil {
		st := exporter.Stats()
		promUint(buf, "vibedb_otel_spans_enqueued_total", "counter", "Total OpenTelemetry spans accepted into the OTLP export ring buffer.", st.Enqueued)
		promUint(buf, "vibedb_otel_spans_exported_total", "counter", "Total OpenTelemetry spans delivered to the OTLP collector.", st.Exported)
		promUint(buf, "vibedb_otel_spans_dropped_total", "counter", "Total OpenTelemetry spans dropped due to a full export ring buffer or closed exporter.", st.Dropped)
		promUint(buf, "vibedb_otel_export_errors_total", "counter", "Total failed OTLP/HTTP batch export attempts.", st.ExportErrors)
		promUint(buf, "vibedb_otel_queue_length", "gauge", "Current number of spans buffered in the OTLP export ring buffer.", uint64(st.QueueLen))
		promUint(buf, "vibedb_otel_queue_capacity", "gauge", "Configured capacity of the OTLP export ring buffer.", uint64(st.QueueCap))
	}
}

func parseBoolQuery(raw string) bool {
	raw = strings.TrimSpace(raw)
	return raw == "1" || strings.EqualFold(raw, "true") || strings.EqualFold(raw, "yes")
}

func writeObservabilityJSON(w http.ResponseWriter, r *http.Request, code int, payload any) {
	writeJSONResponse(w, code, r.Method == http.MethodHead, payload, nil)
}

type observabilityJSONError struct {
	Error string `json:"error"`
}

func writeObservabilityJSONError(w http.ResponseWriter, code int, msg string) {
	writeJSONResponse(w, code, false, observabilityJSONError{Error: msg}, nil)
}
