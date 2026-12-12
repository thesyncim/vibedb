package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/resourceguard"
)

func assertSQLState53100Retryable(t *testing.T, err error, wantSentinel error) {
	t.Helper()
	if !errors.Is(err, wantSentinel) {
		t.Fatalf("err = %v, want %v", err, wantSentinel)
	}
	var sqlErr interface{ SQLState() string }
	if !errors.As(err, &sqlErr) || sqlErr.SQLState() != resourceguard.SQLStateDiskFull {
		t.Fatalf("err %v SQLState = %q, want %q", err, func() string {
			if sqlErr != nil {
				return sqlErr.SQLState()
			}
			return ""
		}(), resourceguard.SQLStateDiskFull)
	}
	var retryErr interface{ Retryable() bool }
	if !errors.As(err, &retryErr) || !retryErr.Retryable() {
		t.Fatalf("err %v Retryable() must be true", err)
	}
}

func TestShardDiskGuardTiersSQLState53100CriticalBypassAndMetrics(t *testing.T) {
	const total = uint64(100) << 30 // 100 GiB simulated filesystem
	var probeMu sync.Mutex
	avail := uint64(50) << 30 // 50% used (Normal)

	var transitions atomic.Int32
	var reclaims atomic.Int32

	dg, err := newRF3DiskSpaceGuard(rf3DiskGuardConfig{
		Paths:           []string{"/var/lib/vibedb/data", "/var/lib/vibedb/wal"},
		SoftPressurePct: defaultDiskSoftPressurePct, // 85% used -> 15% free floor (15 GiB)
		HardReservePct:  defaultDiskHardReservePct,  // 92% used ->  8% free floor ( 8 GiB)
		MinFreeBytes:    defaultDiskMinFreeBytes,    // 256 MiB
		SampleInterval:  10 * time.Millisecond,
		Probe: func(string) (resourceguard.DiskStat, error) {
			probeMu.Lock()
			a := avail
			probeMu.Unlock()
			return resourceguard.DiskStat{TotalBytes: total, AvailableBytes: a, FreeBytes: a}, nil
		},
		OnPressure: func(resourceguard.DiskPressureEvent) { transitions.Add(1) },
		OnReclaim:  func(resourceguard.DiskPressureEvent) { reclaims.Add(1) },
	})
	if err != nil {
		t.Fatalf("newRF3DiskSpaceGuard: %v", err)
	}
	guard := resourceguard.New(resourceguard.Options{DiskGuard: dg})
	resourceguard.InstallGuard(guard)
	monitor := startRF3DiskGuardMonitor(guard, 20*time.Millisecond)
	t.Cleanup(func() { monitor.Close() })

	shardObs, err := startRF3ShardObservability(context.Background(), rf3ShardObservabilityConfig{
		ListenAddress: "127.0.0.1:0",
		ResourceGuard: guard,
		Alive:         func() bool { return true },
		Ready:         func() (bool, string) { return true, "" },
		OTEL:          gatewayruntime.ObservabilityConfig{DisableOTLPEnv: true},
		Logf:          func(string, ...any) {},
	})
	if err != nil {
		t.Fatalf("startRF3ShardObservability: %v", err)
	}
	t.Cleanup(func() { _ = shardObs.Close() })

	metricsURL := "http://" + shardObs.Listener().Addr().String() + "/metrics"
	scrape := func() string {
		t.Helper()
		resp, err := http.Get(metricsURL)
		if err != nil {
			t.Fatalf("GET /metrics: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /metrics HTTP %d", resp.StatusCode)
		}
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}

	// Phase 1: Normal (50% used) — all write classes admitted.
	if err := guard.AdmitWrite(); err != nil {
		t.Fatalf("Normal AdmitWrite = %v", err)
	}
	if err := guard.AdmitWriteClass(resourceguard.WriteClassBulk); err != nil {
		t.Fatalf("Normal AdmitWriteClass(Bulk) = %v", err)
	}
	if err := guard.AdmitWriteClass(resourceguard.WriteClassCritical); err != nil {
		t.Fatalf("Normal AdmitWriteClass(Critical) = %v", err)
	}
	body := scrape()
	for _, want := range []string{
		"vibedb_disk_guard_tier 0\n",
		fmt.Sprintf("vibedb_disk_guard_free_bytes %d\n", uint64(50)<<30),
		"vibedb_disk_guard_used_ratio 0.500000\n",
		`vibedb_disk_guard_rejections_total{class="user"} 0`,
		`vibedb_disk_guard_rejections_total{class="bulk"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("Normal /metrics missing %q\n%s", want, body)
		}
	}

	// Phase 2: SoftPressure (88% used -> 12 GiB free < 15 GiB soft floor).
	// Bulk writes shed with retryable 53100; user DML/DDL and critical WAL/GC still pass!
	probeMu.Lock()
	avail = uint64(12) << 30
	probeMu.Unlock()
	dg.Refresh()

	if dg.Tier() != resourceguard.DiskTierSoftPressure {
		t.Fatalf("Tier = %v, want DiskTierSoftPressure", dg.Tier())
	}
	assertSQLState53100Retryable(t, guard.AdmitWriteClass(resourceguard.WriteClassBulk), resourceguard.ErrDiskSoftPressure)
	if err := guard.AdmitWrite(); err != nil {
		t.Fatalf("SoftPressure user AdmitWrite = %v, want nil", err)
	}
	if err := guard.AdmitWriteClass(resourceguard.WriteClassCritical); err != nil {
		t.Fatalf("SoftPressure critical write = %v, want nil", err)
	}
	if reclaims.Load() < 1 {
		t.Fatal("expected OnReclaim hook to fire in SoftPressure")
	}

	body = scrape()
	for _, want := range []string{
		"vibedb_disk_guard_tier 1\n",
		fmt.Sprintf("vibedb_disk_guard_free_bytes %d\n", uint64(12)<<30),
		"vibedb_disk_guard_used_ratio 0.880000\n",
		`vibedb_disk_guard_rejections_total{class="user"} 0`,
		`vibedb_disk_guard_rejections_total{class="bulk"} 1`,
		`vibedb_resource_watermark_tripped{kind="disk"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("SoftPressure /metrics missing %q\n%s", want, body)
		}
	}

	// Phase 3: HardReserve (95% used -> 5 GiB free < 8 GiB hard floor).
	// User and bulk writes shed with retryable SQLSTATE 53100; Critical WAL/checkpoints/compaction/GC ALWAYS pass!
	probeMu.Lock()
	avail = uint64(5) << 30
	probeMu.Unlock()
	dg.Refresh()

	if dg.Tier() != resourceguard.DiskTierHardReserve {
		t.Fatalf("Tier = %v, want DiskTierHardReserve", dg.Tier())
	}
	assertSQLState53100Retryable(t, guard.AdmitWrite(), resourceguard.ErrDiskHardReserve)
	assertSQLState53100Retryable(t, guard.AdmitWriteClass(resourceguard.WriteClassBulk), resourceguard.ErrDiskHardReserve)
	if err := guard.AdmitWriteClass(resourceguard.WriteClassCritical); err != nil {
		t.Fatalf("HardReserve critical write (WAL/compaction/GC) = %v, want nil", err)
	}
	if err := guard.AdmitRead(); err != nil {
		t.Fatalf("HardReserve AdmitRead = %v, want nil", err)
	}

	body = scrape()
	for _, want := range []string{
		"vibedb_disk_guard_tier 2\n",
		fmt.Sprintf("vibedb_disk_guard_free_bytes %d\n", uint64(5)<<30),
		"vibedb_disk_guard_used_ratio 0.950000\n",
		`vibedb_disk_guard_rejections_total{class="user"} 1`,
		`vibedb_disk_guard_rejections_total{class="bulk"} 2`,
		`vibedb_resource_watermark_tripped{kind="disk"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("HardReserve /metrics missing %q\n%s", want, body)
		}
	}

	// Phase 4: Recovery back to Normal (40% used -> 60 GiB free).
	probeMu.Lock()
	avail = uint64(60) << 30
	probeMu.Unlock()
	dg.Refresh()

	if dg.Tier() != resourceguard.DiskTierNormal {
		t.Fatalf("recovered Tier = %v, want DiskTierNormal", dg.Tier())
	}
	if err := guard.AdmitWrite(); err != nil {
		t.Fatalf("recovered AdmitWrite = %v", err)
	}
	if err := guard.AdmitWriteClass(resourceguard.WriteClassBulk); err != nil {
		t.Fatalf("recovered AdmitWriteClass(Bulk) = %v", err)
	}
	body = scrape()
	if !strings.Contains(body, "vibedb_disk_guard_tier 0\n") {
		t.Fatalf("recovered /metrics expected tier 0:\n%s", body)
	}
	if transitions.Load() < 3 {
		t.Fatalf("expected >= 3 disk tier transitions, got %d", transitions.Load())
	}
}

func TestShardObservabilityOTelMiddlewareAndNoop(t *testing.T) {
	// 1. OTel disabled: 0-alloc noop tracer.
	noopObs, err := startRF3ShardObservability(context.Background(), rf3ShardObservabilityConfig{
		ListenAddress: "127.0.0.1:0",
		Alive:         func() bool { return true },
		Ready:         func() (bool, string) { return true, "" },
		OTEL:          gatewayruntime.ObservabilityConfig{DisableOTLPEnv: true},
		Logf:          func(string, ...any) {},
	})
	if err != nil {
		t.Fatalf("startRF3ShardObservability(noop): %v", err)
	}
	defer func() { _ = noopObs.Close() }()
	if noopObs.Tracer().Enabled() || noopObs.OTLPExporter() != nil {
		t.Fatal("expected disabled tracer and nil exporter when OTLP endpoint is empty")
	}
	baseCtx := context.Background()
	allocs := testing.AllocsPerRun(1000, func() {
		_, sp := noopObs.Tracer().StartSpan(baseCtx, "shard.op")
		sp.End()
	})
	if allocs != 0 {
		t.Fatalf("disabled shard tracer StartSpan allocated %v allocs/op, want 0", allocs)
	}

	// 2. OTel enabled: HTTP middleware records and exports spans to OTLP collector.
	var mu sync.Mutex
	var spanNames []string
	var serviceNames []string
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			ResourceSpans []struct {
				Resource struct {
					Attributes []struct {
						Key   string `json:"key"`
						Value struct {
							StringValue *string `json:"stringValue,omitempty"`
						} `json:"value"`
					} `json:"attributes"`
				} `json:"resource"`
				ScopeSpans []struct {
					Spans []struct {
						Name string `json:"name"`
					} `json:"spans"`
				} `json:"scopeSpans"`
			} `json:"resourceSpans"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		for _, rs := range payload.ResourceSpans {
			for _, a := range rs.Resource.Attributes {
				if a.Key == "service.name" && a.Value.StringValue != nil {
					serviceNames = append(serviceNames, *a.Value.StringValue)
				}
			}
			for _, ss := range rs.ScopeSpans {
				for _, sp := range ss.Spans {
					spanNames = append(spanNames, sp.Name)
				}
			}
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	tracedObs, err := startRF3ShardObservability(context.Background(), rf3ShardObservabilityConfig{
		ListenAddress: "127.0.0.1:0",
		Alive:         func() bool { return true },
		Ready:         func() (bool, string) { return true, "" },
		OTEL: gatewayruntime.ObservabilityConfig{
			OTLPEndpoint:       collector.URL + "/v1/traces",
			OTLPServiceName:    "vibedb-shard-live-test",
			OTLPSampleRatio:    1.0,
			OTLPSampleRatioSet: true,
			OTLPFlushInterval:  15 * time.Millisecond,
		},
		Logf: func(string, ...any) {},
	})
	if err != nil {
		t.Fatalf("startRF3ShardObservability(traced): %v", err)
	}
	baseURL := "http://" + tracedObs.Listener().Addr().String()

	resp, err := http.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	flushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := tracedObs.OTLPExporter().ForceFlush(flushCtx); err != nil {
		t.Fatalf("ForceFlush: %v", err)
	}

	resp, err = http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	metricsBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(string(metricsBytes), "vibedb_otel_spans_exported_total ") {
		t.Fatalf("shard /metrics missing vibedb_otel_spans_exported_total:\n%s", string(metricsBytes))
	}

	if err := tracedObs.Close(); err != nil {
		t.Fatalf("tracedObs.Close: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	foundHealthz := false
	for _, n := range spanNames {
		if strings.Contains(n, "/healthz") {
			foundHealthz = true
		}
	}
	if !foundHealthz {
		t.Fatalf("expected /healthz span exported to OTLP collector; got %v", spanNames)
	}
	foundSvc := false
	for _, s := range serviceNames {
		if s == "vibedb-shard-live-test" {
			foundSvc = true
		}
	}
	if !foundSvc {
		t.Fatalf("expected service.name=vibedb-shard-live-test; got %v", serviceNames)
	}
}

func TestShardDiskGuardAndObservabilityCLIFlags(t *testing.T) {
	// Invalid disk pressure flag combinations rejected on serve-rf3 and serve-node.
	for _, bad := range [][]string{
		{"-manifest", "/nonexistent", "-disk-soft-pressure-pct=95", "-disk-hard-reserve-pct=90"},
		{"-manifest", "/nonexistent", "-disk-soft-pressure-pct=100"},
		{"-manifest", "/nonexistent", "-disk-hard-reserve-pct=-1"},
		{"-manifest", "/nonexistent", "-otel-sample-ratio=1.5"},
		{"-manifest", "/nonexistent", "-otel-sample-ratio=-0.2"},
	} {
		if code := runServeRF3(bad); code != 2 {
			t.Fatalf("runServeRF3(%v) = %d, want 2", bad, code)
		}
		if code := runServeNode(bad); code != 2 {
			t.Fatalf("runServeNode(%v) = %d, want 2", bad, code)
		}
	}

	// Verify rf3DiskGuardPaths collects and deduplicates NodeLog, SourceDataRoot, WAL, and SQL dirs.
	root := t.TempDir()
	m := &rf3Manifest{
		NodeLog: &rf3NodeLogManifest{Path: filepath.Join(root, "wal", "node.wal")},
		ReplicaControl: rf3ManifestReplicaControl{
			SourceDataRoot: filepath.Join(root, "data"),
		},
		Groups: []rf3ManifestGroup{
			{
				WAL: rf3ManifestWAL{Path: filepath.Join(root, "wal", "g1.wal")},
				SQL: rf3ManifestSQL{Path: filepath.Join(root, "data", "g1.vdb")},
			},
			{
				WAL: rf3ManifestWAL{Path: filepath.Join(root, "wal2", "g2.wal")},
				SQL: rf3ManifestSQL{Path: filepath.Join(root, "data", "g2.vdb")},
			},
		},
	}
	paths := rf3DiskGuardPaths(m, filepath.Join(root, "serve-rf3.vibejson"), "")
	want := []string{
		filepath.Join(root, "wal"),
		filepath.Join(root, "data"),
		filepath.Join(root, "wal2"),
	}
	if len(paths) != len(want) {
		t.Fatalf("rf3DiskGuardPaths = %v, want %v", paths, want)
	}
	for i := range want {
		if paths[i] != want[i] {
			t.Fatalf("rf3DiskGuardPaths[%d] = %q, want %q", i, paths[i], want[i])
		}
	}
}
