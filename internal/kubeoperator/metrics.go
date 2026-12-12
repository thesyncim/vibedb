package kubeoperator

import (
	"bytes"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var reconcileDurationBuckets = [...]float64{
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
}

type reconcileCounterKey struct {
	namespace string
	cluster   string
	result    string
}

type clusterMetricKey struct {
	namespace string
	cluster   string
}

// OperatorMetrics tracks operator reconciliation counters, latency histograms,
// cluster phases, and watch stream reconnects in pure Go stdlib Prometheus format.
type OperatorMetrics struct {
	mu              sync.RWMutex
	reconcilesTotal map[reconcileCounterKey]uint64
	reconcileErrors map[clusterMetricKey]uint64
	clusterPhases   map[clusterMetricKey]ClusterPhase
	durationBuckets [len(reconcileDurationBuckets)]uint64
	durationCount   uint64
	durationSumSec  float64
	watchReconnects atomic.Uint64
	alive           atomic.Bool
	ready           atomic.Bool
}

// NewOperatorMetrics initializes an OperatorMetrics collector marked alive and not yet ready.
func NewOperatorMetrics() *OperatorMetrics {
	m := &OperatorMetrics{
		reconcilesTotal: make(map[reconcileCounterKey]uint64),
		reconcileErrors: make(map[clusterMetricKey]uint64),
		clusterPhases:   make(map[clusterMetricKey]ClusterPhase),
	}
	m.alive.Store(true)
	return m
}

func (m *OperatorMetrics) SetAlive(v bool) {
	if m != nil {
		m.alive.Store(v)
	}
}

func (m *OperatorMetrics) SetReady(v bool) {
	if m != nil {
		m.ready.Store(v)
	}
}

func (m *OperatorMetrics) Alive() bool {
	return m == nil || m.alive.Load()
}

func (m *OperatorMetrics) Ready() bool {
	return m != nil && m.ready.Load()
}

func (m *OperatorMetrics) IncWatchReconnect() {
	if m != nil {
		m.watchReconnects.Add(1)
	}
}

func (m *OperatorMetrics) WatchReconnects() uint64 {
	if m == nil {
		return 0
	}
	return m.watchReconnects.Load()
}

// ObserveReconcile records one completed reconciliation pass.
func (m *OperatorMetrics) ObserveReconcile(namespace, cluster, result string, elapsed time.Duration, err error) {
	if m == nil {
		return
	}
	sec := elapsed.Seconds()
	if sec < 0 || math.IsNaN(sec) || math.IsInf(sec, 0) {
		sec = 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reconcilesTotal[reconcileCounterKey{namespace: namespace, cluster: cluster, result: result}]++
	if err != nil {
		m.reconcileErrors[clusterMetricKey{namespace: namespace, cluster: cluster}]++
	}
	m.durationCount++
	m.durationSumSec += sec
	for i, bound := range reconcileDurationBuckets {
		if sec <= bound {
			m.durationBuckets[i]++
		}
	}
}

// SetClusterPhase updates the observed phase gauge for a VibeDBCluster.
func (m *OperatorMetrics) SetClusterPhase(namespace, cluster string, phase ClusterPhase) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.clusterPhases[clusterMetricKey{namespace: namespace, cluster: cluster}] = phase
	m.mu.Unlock()
}

// ClearCluster removes phase gauge state after a VibeDBCluster is deleted.
func (m *OperatorMetrics) ClearCluster(namespace, cluster string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	delete(m.clusterPhases, clusterMetricKey{namespace: namespace, cluster: cluster})
	m.mu.Unlock()
}

// RenderPrometheus formats all operator metrics in Prometheus text exposition format v0.0.4.
func (m *OperatorMetrics) RenderPrometheus() []byte {
	var buf bytes.Buffer

	m.mu.RLock()
	defer m.mu.RUnlock()

	buf.WriteString("# HELP vibedb_operator_reconciles_total Total number of VibeDBCluster reconciliations.\n")
	buf.WriteString("# TYPE vibedb_operator_reconciles_total counter\n")
	recKeys := make([]reconcileCounterKey, 0, len(m.reconcilesTotal))
	for k := range m.reconcilesTotal {
		recKeys = append(recKeys, k)
	}
	sort.Slice(recKeys, func(i, j int) bool {
		if recKeys[i].namespace != recKeys[j].namespace {
			return recKeys[i].namespace < recKeys[j].namespace
		}
		if recKeys[i].cluster != recKeys[j].cluster {
			return recKeys[i].cluster < recKeys[j].cluster
		}
		return recKeys[i].result < recKeys[j].result
	})
	for _, k := range recKeys {
		fmt.Fprintf(&buf, "vibedb_operator_reconciles_total{namespace=%q,cluster=%q,result=%q} %d\n",
			promEscape(k.namespace), promEscape(k.cluster), promEscape(k.result), m.reconcilesTotal[k])
	}

	buf.WriteString("# HELP vibedb_operator_reconcile_errors_total Total number of failed VibeDBCluster reconciliations.\n")
	buf.WriteString("# TYPE vibedb_operator_reconcile_errors_total counter\n")
	errKeys := make([]clusterMetricKey, 0, len(m.reconcileErrors))
	for k := range m.reconcileErrors {
		errKeys = append(errKeys, k)
	}
	sort.Slice(errKeys, func(i, j int) bool {
		if errKeys[i].namespace != errKeys[j].namespace {
			return errKeys[i].namespace < errKeys[j].namespace
		}
		return errKeys[i].cluster < errKeys[j].cluster
	})
	for _, k := range errKeys {
		fmt.Fprintf(&buf, "vibedb_operator_reconcile_errors_total{namespace=%q,cluster=%q} %d\n",
			promEscape(k.namespace), promEscape(k.cluster), m.reconcileErrors[k])
	}

	buf.WriteString("# HELP vibedb_operator_reconcile_duration_seconds Duration of VibeDBCluster reconciliations in seconds.\n")
	buf.WriteString("# TYPE vibedb_operator_reconcile_duration_seconds histogram\n")
	for i, bound := range reconcileDurationBuckets {
		fmt.Fprintf(&buf, "vibedb_operator_reconcile_duration_seconds_bucket{le=%q} %d\n",
			strconv.FormatFloat(bound, 'f', -1, 64), m.durationBuckets[i])
	}
	fmt.Fprintf(&buf, "vibedb_operator_reconcile_duration_seconds_bucket{le=\"+Inf\"} %d\n", m.durationCount)
	fmt.Fprintf(&buf, "vibedb_operator_reconcile_duration_seconds_sum %s\n", strconv.FormatFloat(m.durationSumSec, 'f', 6, 64))
	fmt.Fprintf(&buf, "vibedb_operator_reconcile_duration_seconds_count %d\n", m.durationCount)

	buf.WriteString("# HELP vibedb_operator_cluster_phase Current phase of each managed VibeDBCluster (1 for active phase, 0 otherwise).\n")
	buf.WriteString("# TYPE vibedb_operator_cluster_phase gauge\n")
	phaseKeys := make([]clusterMetricKey, 0, len(m.clusterPhases))
	for k := range m.clusterPhases {
		phaseKeys = append(phaseKeys, k)
	}
	sort.Slice(phaseKeys, func(i, j int) bool {
		if phaseKeys[i].namespace != phaseKeys[j].namespace {
			return phaseKeys[i].namespace < phaseKeys[j].namespace
		}
		return phaseKeys[i].cluster < phaseKeys[j].cluster
	})
	for _, k := range phaseKeys {
		active := m.clusterPhases[k]
		for _, phase := range AllClusterPhases {
			val := 0
			if phase == active {
				val = 1
			}
			fmt.Fprintf(&buf, "vibedb_operator_cluster_phase{namespace=%q,cluster=%q,phase=%q} %d\n",
				promEscape(k.namespace), promEscape(k.cluster), string(phase), val)
		}
	}

	buf.WriteString("# HELP vibedb_operator_watch_reconnects_total Total Kubernetes watch stream reconnect attempts.\n")
	buf.WriteString("# TYPE vibedb_operator_watch_reconnects_total counter\n")
	fmt.Fprintf(&buf, "vibedb_operator_watch_reconnects_total %d\n", m.watchReconnects.Load())

	return buf.Bytes()
}

func promEscape(v string) string {
	return strings.ReplaceAll(strings.ReplaceAll(v, "\n", ""), "\r", "")
}

// Handler returns an HTTP handler exposing /healthz, /readyz, and /metrics.
func (m *OperatorMetrics) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		if !m.Alive() {
			w.WriteHeader(http.StatusServiceUnavailable)
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte("{\"status\":\"closing\"}\n"))
			}
			return
		}
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte("{\"status\":\"ok\"}\n"))
		}
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		if !m.Alive() || !m.Ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte("{\"status\":\"not_ready\"}\n"))
			}
			return
		}
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte("{\"status\":\"ready\"}\n"))
		}
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		body := m.RenderPrometheus()
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write(body)
		}
	})
	return mux
}
