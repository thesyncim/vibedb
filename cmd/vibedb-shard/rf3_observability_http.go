package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/telemetry"
)

const (
	defaultShardOTLPServiceName    = "vibedb-shard"
	shardObsReadHeaderTimeout      = 5 * time.Second
	shardObsReadTimeout            = 10 * time.Second
	shardObsWriteTimeout           = 10 * time.Second
	shardObsIdleTimeout            = 30 * time.Second
	shardObsMaxHeaderBytes         = 8 << 10
	shardObsShutdownTimeout        = 5 * time.Second
)

// rf3ShardObservabilityConfig configures standalone shard HTTP observability
// (/healthz, /readyz, /metrics with DiskSpaceGuard & PITR & OTel metrics) and
// optional OpenTelemetry tracing middleware.
type rf3ShardObservabilityConfig struct {
	ListenAddress string
	TLSConfig     *tls.Config
	ResourceGuard *resourceguard.Guard
	DiskGuard     *resourceguard.DiskSpaceGuard
	NodeMetrics   func(*bytes.Buffer)
	TLS           []gatewayruntime.ObservedTLSProfile
	Alive         func() bool
	Ready         func() (bool, string)
	OTEL          gatewayruntime.ObservabilityConfig
	Logf          func(string, ...any)
}

// rf3ShardObservabilityRuntime owns the standalone shard HTTP observability
// server and optional OpenTelemetry tracer/exporter.
type rf3ShardObservabilityRuntime struct {
	liveObs  *gatewayruntime.LiveObservability
	handler  http.Handler
	server   *http.Server
	listener net.Listener
	done     <-chan struct{}

	closeOnce sync.Once
	closeErr  error
}

func newRF3ShardObservabilityRuntime(cfg rf3ShardObservabilityConfig) (*rf3ShardObservabilityRuntime, error) {
	otelCfg := cfg.OTEL
	if otelCfg.OTLPServiceName == "" {
		otelCfg.OTLPServiceName = defaultShardOTLPServiceName
	}
	liveObs, err := gatewayruntime.NewLiveObservability(otelCfg)
	if err != nil {
		return nil, err
	}

	dg := cfg.DiskGuard
	if dg == nil && cfg.ResourceGuard != nil {
		dg = cfg.ResourceGuard.DiskGuard()
	}

	obsSrc := gatewayruntime.ObservabilitySource{
		Alive: cfg.Alive,
		Ready: cfg.Ready,
		TLS:   cfg.TLS,
	}
	if cfg.ResourceGuard != nil {
		guard := cfg.ResourceGuard
		obsSrc.ResourceGuard = func() resourceguard.Snapshot {
			guard.MaybeRefresh()
			return guard.Snapshot()
		}
	}
	if dg != nil {
		obsSrc.DiskGuard = func() *resourceguard.DiskSpaceGuard {
			dg.MaybeRefresh()
			return dg
		}
	}
	otlpExp := liveObs.OTLPExporter()
	prevNodeMetrics := cfg.NodeMetrics
	if prevNodeMetrics != nil || otlpExp != nil {
		obsSrc.NodeMetrics = func(buf *bytes.Buffer) {
			if prevNodeMetrics != nil {
				prevNodeMetrics(buf)
			}
			if otlpExp != nil {
				gatewayruntime.WriteObservabilityPrometheusMetrics(buf, nil, otlpExp)
			}
		}
	}

	handler := gatewayruntime.NewObservabilityHandler(obsSrc)
	if liveObs.TracingEnabled() {
		handler = telemetry.HTTPMiddleware(liveObs.Tracer(), nil)(handler)
	}

	return &rf3ShardObservabilityRuntime{
		liveObs: liveObs,
		handler: handler,
	}, nil
}

func startRF3ShardObservability(ctx context.Context, cfg rf3ShardObservabilityConfig) (*rf3ShardObservabilityRuntime, error) {
	rt, err := newRF3ShardObservabilityRuntime(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.ListenAddress == "" {
		return rt, nil
	}
	if cfg.TLSConfig == nil {
		if err := requireLoopbackListen(cfg.ListenAddress); err != nil {
			_ = rt.Close()
			return nil, fmt.Errorf("shard observability HTTP without TLS: %w", err)
		}
	}
	ln, err := net.Listen("tcp", cfg.ListenAddress)
	if err != nil {
		_ = rt.Close()
		return nil, fmt.Errorf("listen shard observability HTTP %q: %w", cfg.ListenAddress, err)
	}
	if cfg.TLSConfig != nil {
		ln = tls.NewListener(ln, cfg.TLSConfig.Clone())
	}
	logf := cfg.Logf
	if logf == nil {
		logf = func(format string, args ...any) {
			fmt.Fprintf(os.Stderr, format+"\n", args...)
		}
	}
	srv := &http.Server{
		Handler:           rt.handler,
		ReadHeaderTimeout: shardObsReadHeaderTimeout,
		ReadTimeout:       shardObsReadTimeout,
		WriteTimeout:      shardObsWriteTimeout,
		IdleTimeout:       shardObsIdleTimeout,
		MaxHeaderBytes:    shardObsMaxHeaderBytes,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) && ctx.Err() == nil {
			logf("vibedb-shard: observability HTTP stopped: %v", serveErr)
		}
	}()
	logf("vibedb-shard: observability HTTP serving /healthz, /readyz, /metrics on %s", ln.Addr())
	rt.server = srv
	rt.listener = ln
	rt.done = done
	return rt, nil
}

func (r *rf3ShardObservabilityRuntime) Handler() http.Handler {
	if r == nil {
		return nil
	}
	return r.handler
}

func (r *rf3ShardObservabilityRuntime) Listener() net.Listener {
	if r == nil {
		return nil
	}
	return r.listener
}

func (r *rf3ShardObservabilityRuntime) Tracer() *telemetry.Tracer {
	if r == nil || r.liveObs == nil {
		return nil
	}
	return r.liveObs.Tracer()
}

func (r *rf3ShardObservabilityRuntime) OTLPExporter() *telemetry.OTLPExporter {
	if r == nil || r.liveObs == nil {
		return nil
	}
	return r.liveObs.OTLPExporter()
}

func (r *rf3ShardObservabilityRuntime) Close() error {
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		var err error
		if r.server != nil {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), shardObsShutdownTimeout)
			err = errors.Join(err, r.server.Shutdown(shutdownCtx))
			cancel()
			if r.done != nil {
				<-r.done
			}
		}
		if r.liveObs != nil {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), shardObsShutdownTimeout)
			err = errors.Join(err, r.liveObs.Shutdown(shutdownCtx))
			cancel()
		}
		r.closeErr = err
	})
	return r.closeErr
}
