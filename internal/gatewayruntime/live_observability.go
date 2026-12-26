package gatewayruntime

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/statstatements"
	"github.com/thesyncim/vibedb/internal/telemetry"
)

const (
	defaultGatewayOTLPServiceName = "vibedb-gateway"
	envOTELServiceName            = "OTEL_SERVICE_NAME"
	envOTELTracesSamplerArg       = "OTEL_TRACES_SAMPLER_ARG"
)

// ObservabilityConfig configures live OpenTelemetry tracing, bounded
// pg_stat_statements / pg_stat_activity tracking, and cluster-wide peer
// observability fan-out on a gateway Runtime.
type ObservabilityConfig struct {
	// NodeName identifies this gateway in /debug/v1/stat_statements and
	// /debug/v1/stat_activity responses.
	NodeName string

	// OTLPEndpoint is the OTLP/HTTP traces collector URL (for example
	// http://collector:4318/v1/traces). When empty and DisableOTLPEnv is false,
	// OTEL_EXPORTER_OTLP_TRACES_ENDPOINT and OTEL_EXPORTER_OTLP_ENDPOINT are
	// consulted automatically. When still empty, tracing uses a zero-allocation
	// NoopTracer.
	OTLPEndpoint string

	// DisableOTLPEnv disables automatic fallback to OTEL_EXPORTER_OTLP_* and
	// OTEL_SERVICE_NAME environment variables when explicit fields are empty.
	DisableOTLPEnv bool

	// OTLPServiceName overrides the OpenTelemetry resource service.name
	// attribute (defaults to OTEL_SERVICE_NAME when env lookup is enabled, else
	// "vibedb-gateway").
	OTLPServiceName string

	// OTLPServiceVersion overrides the OpenTelemetry resource service.version
	// attribute (defaults to the local binary cluster version).
	OTLPServiceVersion string

	// OTLPSampleRatio configures root trace sampling probability in [0, 1].
	// When an OTLP endpoint is active and OTLPSampleRatio is 0 with
	// OTLPSampleRatioSet == false, root spans default to AlwaysSample (1.0).
	OTLPSampleRatio    float64
	OTLPSampleRatioSet bool

	// Optional OTLPExporter queue and transport tuning (zero uses defaults).
	OTLPMaxQueueSize  int
	OTLPBatchSize     int
	OTLPFlushInterval time.Duration
	OTLPExportTimeout time.Duration
	OTLPHTTPClient    *http.Client

	// StatStatementsMax bounds distinct normalized SQL fingerprints retained
	// in the local registry (<= 0 defaults to statstatements.DefaultMaxStatements).
	StatStatementsMax int

	// PeerObservabilityEndpoints lists peer gateway HTTP(S) observability base
	// URLs used for ?cluster=true fan-out on /debug/v1/stat_statements and
	// /debug/v1/stat_activity.
	PeerObservabilityEndpoints []string
	PeerHTTPClient             *http.Client
	PeerTimeout                time.Duration
}

func (cfg ObservabilityConfig) validate() error {
	if math.IsNaN(cfg.OTLPSampleRatio) || math.IsInf(cfg.OTLPSampleRatio, 0) ||
		cfg.OTLPSampleRatio < 0 || cfg.OTLPSampleRatio > 1 {
		return fmt.Errorf("%w: observability OTLPSampleRatio %v must be in [0, 1]", ErrInvalidConfig, cfg.OTLPSampleRatio)
	}
	if cfg.StatStatementsMax < 0 {
		return fmt.Errorf("%w: observability StatStatementsMax %d cannot be negative", ErrInvalidConfig, cfg.StatStatementsMax)
	}
	if cfg.OTLPMaxQueueSize < 0 {
		return fmt.Errorf("%w: observability OTLPMaxQueueSize %d cannot be negative", ErrInvalidConfig, cfg.OTLPMaxQueueSize)
	}
	if cfg.OTLPBatchSize < 0 {
		return fmt.Errorf("%w: observability OTLPBatchSize %d cannot be negative", ErrInvalidConfig, cfg.OTLPBatchSize)
	}
	if cfg.OTLPFlushInterval < 0 {
		return fmt.Errorf("%w: observability OTLPFlushInterval %v cannot be negative", ErrInvalidConfig, cfg.OTLPFlushInterval)
	}
	if cfg.OTLPExportTimeout < 0 {
		return fmt.Errorf("%w: observability OTLPExportTimeout %v cannot be negative", ErrInvalidConfig, cfg.OTLPExportTimeout)
	}
	if cfg.PeerTimeout < 0 {
		return fmt.Errorf("%w: observability PeerTimeout %v cannot be negative", ErrInvalidConfig, cfg.PeerTimeout)
	}
	return nil
}

// LiveObservability owns the live OpenTelemetry tracer/exporter, bounded
// pg_stat_statements registry, live session activity tracker, and peer fan-out
// settings attached to a serving Runtime.
type LiveObservability struct {
	nodeName    string
	statements  *statstatements.Registry
	activity    *statstatements.ActivityTracker
	tracer      *telemetry.Tracer
	exporter    *telemetry.OTLPExporter
	peers       []string
	httpClient  *http.Client
	peerTimeout time.Duration

	shutdownOnce sync.Once
	shutdownErr  error
}

// NewLiveObservability constructs a LiveObservability instance from cfg.
// When no OTLP endpoint resolves, a zero-allocation telemetry.NewNoopTracer is
// attached and no background export goroutines are started.
func NewLiveObservability(cfg ObservabilityConfig) (*LiveObservability, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	nodeName := strings.TrimSpace(cfg.NodeName)
	if nodeName == "" {
		nodeName = "gateway-local"
	}

	var endpoint string
	if cfg.DisableOTLPEnv {
		endpoint = strings.TrimSpace(cfg.OTLPEndpoint)
	} else {
		endpoint = telemetry.ResolveOTLPEndpoint(cfg.OTLPEndpoint)
	}

	serviceName := strings.TrimSpace(cfg.OTLPServiceName)
	if serviceName == "" && !cfg.DisableOTLPEnv {
		serviceName = strings.TrimSpace(os.Getenv(envOTELServiceName))
	}
	if serviceName == "" {
		serviceName = defaultGatewayOTLPServiceName
	}

	serviceVersion := strings.TrimSpace(cfg.OTLPServiceVersion)
	if serviceVersion == "" {
		serviceVersion = clusterversion.LocalNodeVersion().BinaryVersion.String()
	}

	tracer := telemetry.NewNoopTracer()
	var exporter *telemetry.OTLPExporter
	if endpoint != "" {
		var err error
		exporter, err = telemetry.NewOTLPExporter(telemetry.OTLPConfig{
			Endpoint:       endpoint,
			ServiceName:    serviceName,
			ServiceVersion: serviceVersion,
			MaxQueueSize:   cfg.OTLPMaxQueueSize,
			BatchSize:      cfg.OTLPBatchSize,
			FlushInterval:  cfg.OTLPFlushInterval,
			ExportTimeout:  cfg.OTLPExportTimeout,
			HTTPClient:     cfg.OTLPHTTPClient,
		})
		if err != nil {
			return nil, fmt.Errorf("gatewayruntime: init OTLP exporter: %w", err)
		}
		sampler := buildOTLPSampler(cfg.OTLPSampleRatio, cfg.OTLPSampleRatioSet)
		tracer = telemetry.NewTracer(telemetry.TracerConfig{
			ServiceName:    serviceName,
			ServiceVersion: serviceVersion,
			Sampler:        sampler,
			Exporter:       exporter,
		})
	}

	peers := normalizePeerEndpoints(cfg.PeerObservabilityEndpoints)
	peerTimeout := cfg.PeerTimeout
	if peerTimeout <= 0 {
		peerTimeout = statstatements.DefaultPeerTimeout
	}

	peerClient := cfg.PeerHTTPClient
	if peerClient == nil && tracer.Enabled() {
		peerClient = &http.Client{
			Timeout:   peerTimeout,
			Transport: telemetry.HTTPTransport(tracer, nil),
		}
	}

	return &LiveObservability{
		nodeName:    nodeName,
		statements:  statstatements.NewRegistry(cfg.StatStatementsMax),
		activity:    statstatements.NewActivityTracker(nodeName),
		tracer:      tracer,
		exporter:    exporter,
		peers:       peers,
		httpClient:  peerClient,
		peerTimeout: peerTimeout,
	}, nil
}

func buildOTLPSampler(ratio float64, ratioSet bool) telemetry.Sampler {
	if !ratioSet && ratio == 0 {
		return telemetry.ParentBased(telemetry.AlwaysSample())
	}
	if ratio <= 0 {
		return telemetry.ParentBased(telemetry.NeverSample())
	}
	if ratio >= 1 {
		return telemetry.ParentBased(telemetry.AlwaysSample())
	}
	return telemetry.ParentBased(telemetry.RatioSample(ratio))
}

func normalizePeerEndpoints(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	out := make([]string, 0, len(raw))
	seen := bytemap.NewSet(len(raw))
	for _, entry := range raw {
		for _, part := range strings.Split(entry, ",") {
			ep := strings.TrimRight(strings.TrimSpace(part), "/")
			if ep == "" {
				continue
			}
			if !seen.AddString(ep) {
				continue
			}
			out = append(out, ep)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// NodeName returns the gateway label used in observability payloads.
func (o *LiveObservability) NodeName() string {
	if o == nil {
		return ""
	}
	return o.nodeName
}

// Tracer returns the configured OpenTelemetry tracer (NoopTracer when disabled).
func (o *LiveObservability) Tracer() *telemetry.Tracer {
	if o == nil {
		return nil
	}
	return o.tracer
}

// TracingEnabled reports whether active OpenTelemetry tracing is enabled.
func (o *LiveObservability) TracingEnabled() bool {
	return o != nil && o.tracer.Enabled()
}

// OTLPExporter returns the active OTLP exporter, or nil when tracing is disabled.
func (o *LiveObservability) OTLPExporter() *telemetry.OTLPExporter {
	if o == nil {
		return nil
	}
	return o.exporter
}

// Statements returns the local bounded pg_stat_statements registry.
func (o *LiveObservability) Statements() *statstatements.Registry {
	if o == nil {
		return nil
	}
	return o.statements
}

// Activity returns the local live pg_stat_activity session tracker.
func (o *LiveObservability) Activity() *statstatements.ActivityTracker {
	if o == nil {
		return nil
	}
	return o.activity
}

// Peers returns a copy of the configured peer gateway observability base URLs.
func (o *LiveObservability) Peers() []string {
	if o == nil || len(o.peers) == 0 {
		return nil
	}
	out := make([]string, len(o.peers))
	copy(out, o.peers)
	return out
}

// StartQuerySpan starts an OpenTelemetry span for op. When tracing is disabled,
// this method executes with strictly 0 B/op and 0 allocs/op.
func (o *LiveObservability) StartQuerySpan(ctx context.Context, op string, opts ...telemetry.SpanStartOption) (context.Context, telemetry.Span) {
	if o == nil || !o.tracer.Enabled() {
		return ctx, telemetry.Span{}
	}
	return o.tracer.StartSpan(ctx, op, opts...)
}

// RecordQueryStat normalizes and records one completed SQL execution into the
// statement registry.
func (o *LiveObservability) RecordQueryStat(dbName, userName, sql string, d time.Duration, rows int64, err error) uint64 {
	if o == nil || o.statements == nil {
		return 0
	}
	return o.statements.RecordQuery(dbName, userName, sql, d, rows, err)
}

// RecordQueryObservation records a detailed Observation into the statement
// registry.
func (o *LiveObservability) RecordQueryObservation(obs statstatements.Observation) uint64 {
	if o == nil || o.statements == nil {
		return 0
	}
	return o.statements.Record(obs)
}

// DebugConfig returns the DebugObservabilityConfig backing /debug/v1/* routes.
func (o *LiveObservability) DebugConfig() DebugObservabilityConfig {
	if o == nil {
		return DebugObservabilityConfig{}
	}
	return DebugObservabilityConfig{
		NodeName:     o.nodeName,
		Statements:   o.statements,
		Activity:     o.activity,
		PeerGateways: o.peers,
		HTTPClient:   o.httpClient,
		PeerTimeout:  o.peerTimeout,
		Tracer:       o.tracer,
		OTLPExporter: o.exporter,
	}
}

// NewHTTPHandler composes /healthz, /readyz, /metrics (with statement, OTel,
// and disk-guard metrics), /debug/v1/stat_statements, /debug/v1/stat_activity,
// and OTel HTTP middleware when tracing is enabled.
func (o *LiveObservability) NewHTTPHandler(base ObservabilitySource) http.Handler {
	if o == nil {
		return NewObservabilityHandler(base)
	}
	return NewFullObservabilityHandler(base, o.DebugConfig())
}

// Shutdown flushes and stops the async OTLP exporter if enabled. Safe to call
// multiple times.
func (o *LiveObservability) Shutdown(ctx context.Context) error {
	if o == nil || o.tracer == nil {
		return nil
	}
	o.shutdownOnce.Do(func() {
		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), observabilityShutdownTimeout)
			defer cancel()
		}
		o.shutdownErr = o.tracer.Shutdown(ctx)
	})
	return o.shutdownErr
}

// Observability returns the live observability component attached to runtime.
func (runtime *Runtime) Observability() *LiveObservability {
	if runtime == nil {
		return nil
	}
	return runtime.liveObs
}

// Tracer returns the runtime's OpenTelemetry tracer (NoopTracer when disabled).
func (runtime *Runtime) Tracer() *telemetry.Tracer {
	if runtime == nil || runtime.liveObs == nil {
		return nil
	}
	return runtime.liveObs.tracer
}

// StatStatements returns the runtime's bounded pg_stat_statements registry.
func (runtime *Runtime) StatStatements() *statstatements.Registry {
	if runtime == nil || runtime.liveObs == nil {
		return nil
	}
	return runtime.liveObs.statements
}

// ActivityTracker returns the runtime's live pg_stat_activity tracker.
func (runtime *Runtime) ActivityTracker() *statstatements.ActivityTracker {
	if runtime == nil || runtime.liveObs == nil {
		return nil
	}
	return runtime.liveObs.activity
}

// ObservabilityListener returns the bound HTTP observability listener, or nil
// when MetricsHTTPListenAddress is disabled or Serve has not started it.
func (runtime *Runtime) ObservabilityListener() net.Listener {
	if runtime == nil {
		return nil
	}
	return runtime.observabilityListener
}

// StartQuerySpan starts an OpenTelemetry span for op on runtime. When tracing
// is disabled, it executes on a strictly 0 B/op, 0 allocs/op fast path.
func (runtime *Runtime) StartQuerySpan(ctx context.Context, op string, opts ...telemetry.SpanStartOption) (context.Context, telemetry.Span) {
	if runtime == nil || runtime.liveObs == nil || !runtime.liveObs.tracer.Enabled() {
		return ctx, telemetry.Span{}
	}
	return runtime.liveObs.tracer.StartSpan(ctx, op, opts...)
}

// RecordQueryStat records one completed SQL execution into runtime's
// stat_statements registry and returns its deterministic QueryID.
func (runtime *Runtime) RecordQueryStat(dbName, userName, sql string, d time.Duration, rows int64, err error) uint64 {
	if runtime == nil || runtime.liveObs == nil {
		return 0
	}
	return runtime.liveObs.RecordQueryStat(dbName, userName, sql, d, rows, err)
}

// RecordQueryObservation records one detailed SQL execution Observation into
// runtime's stat_statements registry.
func (runtime *Runtime) RecordQueryObservation(obs statstatements.Observation) uint64 {
	if runtime == nil || runtime.liveObs == nil {
		return 0
	}
	return runtime.liveObs.RecordQueryObservation(obs)
}

func (runtime *Runtime) initLiveObservability() error {
	cfg := runtime.config.Observability
	if strings.TrimSpace(cfg.NodeName) == "" {
		if runtime.config.InternalAuthority.Node != ([16]byte{}) {
			cfg.NodeName = fmt.Sprintf("%x", runtime.config.InternalAuthority.Node)
		} else {
			cfg.NodeName = "gateway-local"
		}
	}
	obs, err := NewLiveObservability(cfg)
	if err != nil {
		return err
	}
	runtime.liveObs = obs
	return nil
}

func (runtime *Runtime) newObservabilityHTTPHandler(base ObservabilitySource) http.Handler {
	if runtime != nil && runtime.liveObs != nil {
		return runtime.liveObs.NewHTTPHandler(base)
	}
	return NewObservabilityHandler(base)
}

// WriteDiskSpaceGuardPrometheusMetrics appends tiered ENOSPC DiskSpaceGuard
// state gauges and rejection counters to buf in Prometheus v0.0.4 text format.
func WriteDiskSpaceGuardPrometheusMetrics(buf *bytes.Buffer, dg *resourceguard.DiskSpaceGuard) {
	if buf == nil || dg == nil {
		return
	}
	snap := dg.Snapshot()
	var dirBuf [8]resourceguard.DiskDirSnapshot
	dirs := dg.DirSnapshots(dirBuf[:0])

	usedRatio := 0.0
	for _, d := range dirs {
		if !d.ProbeOK || d.TotalBytes == 0 {
			continue
		}
		var used uint64
		if d.TotalBytes > d.AvailableBytes {
			used = d.TotalBytes - d.AvailableBytes
		}
		r := float64(used) / float64(d.TotalBytes)
		if r > usedRatio {
			usedRatio = r
		}
	}
	if usedRatio > 1 {
		usedRatio = 1
	}

	buf.WriteString("# HELP vibedb_disk_guard_tier Current tiered ENOSPC disk headroom guard tier (0=normal, 1=soft_pressure, 2=hard_reserve).\n")
	buf.WriteString("# TYPE vibedb_disk_guard_tier gauge\n")
	fmt.Fprintf(buf, "vibedb_disk_guard_tier %d\n", snap.Tier)

	buf.WriteString("# HELP vibedb_disk_guard_free_bytes Minimum available filesystem bytes across monitored data and WAL directories.\n")
	buf.WriteString("# TYPE vibedb_disk_guard_free_bytes gauge\n")
	fmt.Fprintf(buf, "vibedb_disk_guard_free_bytes %d\n", snap.MinAvailableBytes)

	buf.WriteString("# HELP vibedb_disk_guard_used_ratio Highest filesystem used-space ratio (0..1) across monitored data and WAL directories.\n")
	buf.WriteString("# TYPE vibedb_disk_guard_used_ratio gauge\n")
	fmt.Fprintf(buf, "vibedb_disk_guard_used_ratio %s\n", strconv.FormatFloat(usedRatio, 'f', 6, 64))

	buf.WriteString("# HELP vibedb_disk_guard_rejections_total Cumulative writes rejected by DiskSpaceGuard by write class.\n")
	buf.WriteString("# TYPE vibedb_disk_guard_rejections_total counter\n")
	fmt.Fprintf(buf, "vibedb_disk_guard_rejections_total{class=\"user\"} %d\n", snap.UserRejections)
	fmt.Fprintf(buf, "vibedb_disk_guard_rejections_total{class=\"bulk\"} %d\n", snap.BulkRejections)

	buf.WriteString("# HELP vibedb_disk_guard_reclaim_triggers_total Cumulative compaction/reclaim hooks triggered by DiskSpaceGuard under pressure.\n")
	buf.WriteString("# TYPE vibedb_disk_guard_reclaim_triggers_total counter\n")
	fmt.Fprintf(buf, "vibedb_disk_guard_reclaim_triggers_total %d\n", snap.ReclaimTriggers)

	buf.WriteString("# HELP vibedb_disk_guard_probe_errors_total Cumulative filesystem Statfs probe errors observed by DiskSpaceGuard.\n")
	buf.WriteString("# TYPE vibedb_disk_guard_probe_errors_total counter\n")
	fmt.Fprintf(buf, "vibedb_disk_guard_probe_errors_total %d\n", snap.ProbeErrors)
}

// ParseOTELSampleRatioEnv parses OTEL_TRACES_SAMPLER_ARG when set to a valid
// floating-point sampling ratio in [0, 1].
func ParseOTELSampleRatioEnv() (ratio float64, ok bool, err error) {
	raw := strings.TrimSpace(os.Getenv(envOTELTracesSamplerArg))
	if raw == "" {
		return 0, false, nil
	}
	v, parseErr := strconv.ParseFloat(raw, 64)
	if parseErr != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1 {
		return 0, true, fmt.Errorf("invalid %s=%q: must be a float in [0, 1]", envOTELTracesSamplerArg, raw)
	}
	return v, true, nil
}

// OTELFlagBindings holds parsed OpenTelemetry tracing CLI flags shared by
// gateway and shard commands.
type OTELFlagBindings struct {
	fs                 *flag.FlagSet
	defaultServiceName string
	endpoint           *string
	serviceName        *string
	sampleRatio        *float64
}

// RegisterOTELFlags registers --otel-endpoint, --otel-service-name, and
// --otel-sample-ratio on fs.
func RegisterOTELFlags(fs *flag.FlagSet, defaultServiceName string) *OTELFlagBindings {
	if defaultServiceName == "" {
		defaultServiceName = defaultGatewayOTLPServiceName
	}
	return &OTELFlagBindings{
		fs:                 fs,
		defaultServiceName: defaultServiceName,
		endpoint:           fs.String("otel-endpoint", "", "optional OTLP/HTTP traces URL (falls back to OTEL_EXPORTER_OTLP_TRACES_ENDPOINT / OTEL_EXPORTER_OTLP_ENDPOINT; empty uses 0-alloc noop tracer)"),
		serviceName:        fs.String("otel-service-name", "", fmt.Sprintf("optional OpenTelemetry service.name resource attribute (defaults to OTEL_SERVICE_NAME or %s)", defaultServiceName)),
		sampleRatio:        fs.Float64("otel-sample-ratio", 1.0, "OpenTelemetry root trace sampling ratio in [0, 1] when OTLP tracing is enabled"),
	}
}

// Config validates the parsed OTel flags and converts them to an ObservabilityConfig.
func (b *OTELFlagBindings) Config() (ObservabilityConfig, error) {
	if b == nil {
		return ObservabilityConfig{}, nil
	}
	ratio := *b.sampleRatio
	ratioSet := flagWasSet(b.fs, "otel-sample-ratio")
	if !ratioSet {
		if envRatio, ok, err := ParseOTELSampleRatioEnv(); err != nil {
			return ObservabilityConfig{}, err
		} else if ok {
			ratio = envRatio
			ratioSet = true
		}
	}
	serviceName := strings.TrimSpace(*b.serviceName)
	if serviceName == "" {
		serviceName = strings.TrimSpace(os.Getenv(envOTELServiceName))
	}
	if serviceName == "" {
		serviceName = b.defaultServiceName
	}
	cfg := ObservabilityConfig{
		OTLPEndpoint:       strings.TrimSpace(*b.endpoint),
		OTLPServiceName:    serviceName,
		OTLPSampleRatio:    ratio,
		OTLPSampleRatioSet: ratioSet,
	}
	if err := cfg.validate(); err != nil {
		return ObservabilityConfig{}, err
	}
	return cfg, nil
}

// ObservabilityFlagBindings holds parsed OpenTelemetry, stat_statements, and
// peer observability fan-out CLI flags.
type ObservabilityFlagBindings struct {
	*OTELFlagBindings
	statStatementsMax *int
	peerEndpoints     repeatedFlag
}

// RegisterObservabilityFlags registers OTel tracing, stat_statements capacity,
// and peer observability fan-out flags on fs.
func RegisterObservabilityFlags(fs *flag.FlagSet, defaultServiceName string) *ObservabilityFlagBindings {
	b := &ObservabilityFlagBindings{
		OTELFlagBindings:  RegisterOTELFlags(fs, defaultServiceName),
		statStatementsMax: fs.Int("stat-statements-max", statstatements.DefaultMaxStatements, "maximum distinct normalized SQL fingerprints retained in /debug/v1/stat_statements"),
	}
	fs.Var(&b.peerEndpoints, "peer-observability-endpoint", "peer gateway HTTP(S) observability base URL for ?cluster=true fan-out (repeatable or comma-separated)")
	return b
}

// Config validates the parsed observability flags and returns an ObservabilityConfig.
func (b *ObservabilityFlagBindings) Config() (ObservabilityConfig, error) {
	if b == nil {
		return ObservabilityConfig{}, nil
	}
	cfg, err := b.OTELFlagBindings.Config()
	if err != nil {
		return ObservabilityConfig{}, err
	}
	cfg.StatStatementsMax = *b.statStatementsMax
	cfg.PeerObservabilityEndpoints = normalizePeerEndpoints(b.peerEndpoints)
	if err := cfg.validate(); err != nil {
		return ObservabilityConfig{}, err
	}
	return cfg, nil
}
