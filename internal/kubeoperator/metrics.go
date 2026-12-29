package kubeoperator

import (
	"bytes"
	"cmp"
	"math"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/memlife"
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

type metricsSnapshot struct {
	version    uint64
	reconnects uint64
	body       []byte
}

type metricsRenderScratch struct {
	buf       []byte
	recKeys   []reconcileCounterKey
	errKeys   []clusterMetricKey
	phaseKeys []clusterMetricKey
}

const (
	maxMetricsBuffer = 256 << 10
	maxMetricKeys    = 1024
)

func (s *metricsRenderScratch) reset() bool {
	s.buf = memlife.ReuseBytes(s.buf, maxMetricsBuffer)
	s.recKeys = memlife.ResetSlice(s.recKeys, maxMetricKeys)
	s.errKeys = memlife.ResetSlice(s.errKeys, maxMetricKeys)
	s.phaseKeys = memlife.ResetSlice(s.phaseKeys, maxMetricKeys)
	return true
}

var metricsScratchPool = memlife.NewPool(func() *metricsRenderScratch {
	return &metricsRenderScratch{buf: make([]byte, 0, 2048)}
}, (*metricsRenderScratch).reset)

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
	version         atomic.Uint64
	snap            atomic.Pointer[metricsSnapshot]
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
	m.version.Add(1)
	m.mu.Unlock()
}

// SetClusterPhase updates the observed phase gauge for a VibeDBCluster.
func (m *OperatorMetrics) SetClusterPhase(namespace, cluster string, phase ClusterPhase) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.clusterPhases[clusterMetricKey{namespace: namespace, cluster: cluster}] = phase
	m.version.Add(1)
	m.mu.Unlock()
}

// ClearCluster removes phase gauge state after a VibeDBCluster is deleted.
func (m *OperatorMetrics) ClearCluster(namespace, cluster string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	delete(m.clusterPhases, clusterMetricKey{namespace: namespace, cluster: cluster})
	m.version.Add(1)
	m.mu.Unlock()
}

var reconcileDurationBucketLabels = func() [len(reconcileDurationBuckets)]string {
	var labels [len(reconcileDurationBuckets)]string
	for i, bound := range reconcileDurationBuckets {
		labels[i] = strconv.FormatFloat(bound, 'f', -1, 64)
	}
	return labels
}()

// cachedPrometheus returns an immutable Prometheus snapshot without locking
// when no metric has changed since the last render.
func (m *OperatorMetrics) cachedPrometheus() []byte {
	ver := m.version.Load()
	rc := m.watchReconnects.Load()
	if snap := m.snap.Load(); snap != nil && snap.version == ver && snap.reconnects == rc {
		return snap.body
	}

	scratch := metricsScratchPool.Get()
	defer metricsScratchPool.Put(scratch)

	m.mu.RLock()
	ver = m.version.Load()
	rc = m.watchReconnects.Load()
	if snap := m.snap.Load(); snap != nil && snap.version == ver && snap.reconnects == rc {
		m.mu.RUnlock()
		return snap.body
	}
	rendered := m.appendPrometheusLocked(scratch, rc)
	body := bytes.Clone(rendered)
	m.mu.RUnlock()

	for {
		cur := m.snap.Load()
		if cur != nil && (cur.version > ver || (cur.version == ver && cur.reconnects >= rc)) {
			return cur.body
		}
		if m.snap.CompareAndSwap(cur, &metricsSnapshot{version: ver, reconnects: rc, body: body}) {
			return body
		}
	}
}

// RenderPrometheus formats all operator metrics in Prometheus text exposition format v0.0.4.
func (m *OperatorMetrics) RenderPrometheus() []byte {
	return bytes.Clone(m.cachedPrometheus())
}

// AppendPrometheus appends all operator metrics in Prometheus text exposition
// format v0.0.4 into dst[:0], reusing dst when it has sufficient capacity.
func (m *OperatorMetrics) AppendPrometheus(dst []byte) []byte {
	ver := m.version.Load()
	rc := m.watchReconnects.Load()
	if snap := m.snap.Load(); snap != nil && snap.version == ver && snap.reconnects == rc {
		return append(dst[:0], snap.body...)
	}
	return append(dst[:0], m.cachedPrometheus()...)
}

func appendSortedMapKeys[K comparable, V any](dst []K, m map[K]V, compare func(a, b K) int) []K {
	keys := dst[:0]
	for k := range m {
		keys = append(keys, k)
	}
	if len(keys) > 1 {
		slices.SortFunc(keys, compare)
	}
	return keys
}

func appendPromClusterPrefix(buf []byte, metric, ns, cluster string) []byte {
	buf = append(buf, metric...)
	buf = append(buf, "{namespace="...)
	buf = appendPromQuoted(buf, ns)
	buf = append(buf, ",cluster="...)
	return appendPromQuoted(buf, cluster)
}

func (m *OperatorMetrics) appendPrometheusLocked(scratch *metricsRenderScratch, reconnects uint64) []byte {
	buf := scratch.buf[:0]

	buf = append(buf, "# HELP vibedb_operator_reconciles_total Total number of VibeDBCluster reconciliations.\n# TYPE vibedb_operator_reconciles_total counter\n"...)
	scratch.recKeys = appendSortedMapKeys(scratch.recKeys, m.reconcilesTotal, func(a, b reconcileCounterKey) int {
		if c := cmp.Compare(a.namespace, b.namespace); c != 0 {
			return c
		}
		if c := cmp.Compare(a.cluster, b.cluster); c != 0 {
			return c
		}
		return cmp.Compare(a.result, b.result)
	})
	for _, k := range scratch.recKeys {
		buf = appendPromClusterPrefix(buf, "vibedb_operator_reconciles_total", k.namespace, k.cluster)
		buf = append(buf, ",result="...)
		buf = appendPromQuoted(buf, k.result)
		buf = append(buf, "} "...)
		buf = strconv.AppendUint(buf, m.reconcilesTotal[k], 10)
		buf = append(buf, '\n')
	}

	buf = append(buf, "# HELP vibedb_operator_reconcile_errors_total Total number of failed VibeDBCluster reconciliations.\n# TYPE vibedb_operator_reconcile_errors_total counter\n"...)
	scratch.errKeys = appendSortedMapKeys(scratch.errKeys, m.reconcileErrors, cmpClusterMetricKey)
	for _, k := range scratch.errKeys {
		buf = appendPromClusterPrefix(buf, "vibedb_operator_reconcile_errors_total", k.namespace, k.cluster)
		buf = append(buf, "} "...)
		buf = strconv.AppendUint(buf, m.reconcileErrors[k], 10)
		buf = append(buf, '\n')
	}

	buf = append(buf, "# HELP vibedb_operator_reconcile_duration_seconds Duration of VibeDBCluster reconciliations in seconds.\n# TYPE vibedb_operator_reconcile_duration_seconds histogram\n"...)
	for i, label := range reconcileDurationBucketLabels {
		buf = append(buf, "vibedb_operator_reconcile_duration_seconds_bucket{le=\""...)
		buf = append(buf, label...)
		buf = append(buf, "\"} "...)
		buf = strconv.AppendUint(buf, m.durationBuckets[i], 10)
		buf = append(buf, '\n')
	}
	buf = append(buf, "vibedb_operator_reconcile_duration_seconds_bucket{le=\"+Inf\"} "...)
	buf = strconv.AppendUint(buf, m.durationCount, 10)
	buf = append(buf, "\nvibedb_operator_reconcile_duration_seconds_sum "...)
	buf = strconv.AppendFloat(buf, m.durationSumSec, 'f', 6, 64)
	buf = append(buf, "\nvibedb_operator_reconcile_duration_seconds_count "...)
	buf = strconv.AppendUint(buf, m.durationCount, 10)
	buf = append(buf, '\n')

	buf = append(buf, "# HELP vibedb_operator_cluster_phase Current phase of each managed VibeDBCluster (1 for active phase, 0 otherwise).\n# TYPE vibedb_operator_cluster_phase gauge\n"...)
	scratch.phaseKeys = appendSortedMapKeys(scratch.phaseKeys, m.clusterPhases, cmpClusterMetricKey)
	for _, k := range scratch.phaseKeys {
		active := m.clusterPhases[k]
		for _, phase := range AllClusterPhases {
			buf = appendPromClusterPrefix(buf, "vibedb_operator_cluster_phase", k.namespace, k.cluster)
			buf = append(buf, ",phase=\""...)
			buf = append(buf, phase...)
			if phase == active {
				buf = append(buf, "\"} 1\n"...)
			} else {
				buf = append(buf, "\"} 0\n"...)
			}
		}
	}

	buf = append(buf, "# HELP vibedb_operator_watch_reconnects_total Total Kubernetes watch stream reconnect attempts.\n# TYPE vibedb_operator_watch_reconnects_total counter\nvibedb_operator_watch_reconnects_total "...)
	buf = strconv.AppendUint(buf, reconnects, 10)
	buf = append(buf, '\n')

	scratch.buf = buf
	return buf
}

func appendPromQuoted(dst []byte, v string) []byte {
	for i := range len(v) {
		c := v[i]
		if c < 0x20 || c >= 0x7f || c == '"' || c == '\\' {
			return appendPromQuotedSlow(dst, v)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, v...)
	return append(dst, '"')
}

func appendPromQuotedSlow(dst []byte, v string) []byte {
	var clean []byte
	for i := range len(v) {
		if v[i] == '\n' || v[i] == '\r' {
			if clean == nil {
				clean = make([]byte, 0, len(v)-1)
				clean = append(clean, v[:i]...)
			}
			continue
		}
		if clean != nil {
			clean = append(clean, v[i])
		}
	}
	if clean != nil {
		return strconv.AppendQuote(dst, string(clean))
	}
	return strconv.AppendQuote(dst, v)
}

func cmpClusterMetricKey(a, b clusterMetricKey) int {
	if c := cmp.Compare(a.namespace, b.namespace); c != 0 {
		return c
	}
	return cmp.Compare(a.cluster, b.cluster)
}

func allowGETOrHEAD(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return true
	}
	w.Header().Set("Allow", "GET, HEAD")
	w.WriteHeader(http.StatusMethodNotAllowed)
	return false
}

func writeJSONProbe(w http.ResponseWriter, r *http.Request, ok bool, okBody, failBody string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	code, body := http.StatusOK, okBody
	if !ok {
		code, body = http.StatusServiceUnavailable, failBody
	}
	w.WriteHeader(code)
	if r.Method == http.MethodGet {
		_, _ = w.Write([]byte(body))
	}
}

// Handler returns an HTTP handler exposing /healthz, /readyz, and /metrics.
func (m *OperatorMetrics) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if allowGETOrHEAD(w, r) {
			writeJSONProbe(w, r, m.Alive(), "{\"status\":\"ok\"}\n", "{\"status\":\"closing\"}\n")
		}
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if allowGETOrHEAD(w, r) {
			writeJSONProbe(w, r, m.Alive() && m.Ready(), "{\"status\":\"ready\"}\n", "{\"status\":\"not_ready\"}\n")
		}
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if !allowGETOrHEAD(w, r) {
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		body := m.cachedPrometheus()
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write(body)
		}
	})
	return mux
}
