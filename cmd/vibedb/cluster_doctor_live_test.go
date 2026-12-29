//go:build !norepl

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb-ext/statstatements"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/resourceguard"
)

func liveDoctorStaticCatalog(t *testing.T) string {
	t.Helper()
	manifest, err := distribution.NewManifest("orders", 1, []distribution.Shard{{
		ID:                   "s0",
		AllocationGeneration: 1,
		Range:                distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		Leaders:              []distribution.EndpointID{"node-1"},
	}})
	if err != nil {
		t.Fatalf("NewManifest: %v", err)
	}
	snap, err := gateway.NewSnapshot(distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: "orders", Arity: 1, MapperVersion: 1}},
		Placements:    []distribution.TablePlacement{{Table: "orders", Distribution: "orders", Columns: []string{"/id"}}},
		Manifests:     []*distribution.Manifest{manifest},
	}, map[distribution.EndpointID]string{"node-1": "127.0.0.1:1"}, 1)
	if err != nil {
		t.Fatalf("NewSnapshot: %v", err)
	}
	path := filepath.Join(t.TempDir(), "catalog.vibejson")
	if err := gateway.SaveSnapshot(path, snap); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	return path
}

func TestClusterDoctorLiveWiredGatewayAndShardObservability(t *testing.T) {
	// 1. Start a live OTLP collector to verify gateway OTel wiring alongside doctor.
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	// 2. Start a real live gatewayruntime.Runtime with full wired observability
	// (/healthz, /readyz, /metrics, /debug/v1/stat_statements, /debug/v1/stat_activity, OTel).
	gw, err := gatewayruntime.Open(context.Background(), gatewayruntime.Config{
		CatalogPath:              liveDoctorStaticCatalog(t),
		DevStaticCatalog:         true,
		DevPlaintext:             true,
		ListenAddress:            "127.0.0.1:0",
		MetricsHTTPListenAddress: "127.0.0.1:0",
		Observability: gatewayruntime.ObservabilityConfig{
			NodeName:           "gw-live-1",
			OTLPEndpoint:       collector.URL + "/v1/traces",
			OTLPServiceName:    "vibedb-gateway-doctor-live",
			OTLPSampleRatio:    1.0,
			OTLPSampleRatioSet: true,
			OTLPFlushInterval:  20 * time.Millisecond,
			StatStatementsMax:  128,
		},
		Logf: func(string, ...any) {},
	})
	if err != nil {
		t.Fatalf("gatewayruntime.Open: %v", err)
	}
	gwServeDone := make(chan error, 1)
	go func() { gwServeDone <- gw.Serve(context.Background()) }()
	t.Cleanup(func() {
		_ = gw.Drain(context.Background())
		<-gwServeDone
		_ = gw.Close()
	})
	select {
	case <-gw.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for gateway runtime readiness")
	}
	gwURL := "http://" + gw.ObservabilityListener().Addr().String()

	// Seed healthy fast queries and active session on live gateway.
	for i := 0; i < 12; i++ {
		gw.RecordQueryStat("prod", "app", "SELECT * FROM orders WHERE id = 1", 3*time.Millisecond, 1, nil)
	}
	gw.ActivityTracker().Upsert(statstatements.ActivityEntry{
		PID:     101,
		User:    "app",
		State:   "active",
		Query:   "SELECT * FROM orders WHERE id = 1",
		TxAgeMs: 25,
	})

	// 3. Start a live shard observability HTTP server backed by a real
	// resourceguard.Guard + resourceguard.DiskSpaceGuard with controllable disk headroom.
	const diskTotal = uint64(100) << 30
	var diskMu sync.Mutex
	diskAvail := uint64(50) << 30 // 50% used -> DiskTierNormal

	diskGuard := resourceguard.NewDiskSpaceGuard(resourceguard.DiskSpaceOptions{
		Paths:              []string{"/var/lib/vibedb/shard-1"},
		HardReserveBytes:   256 << 20,
		SoftReserveBytes:   512 << 20,
		HardReservePercent: 8,  // 92% used
		SoftReservePercent: 15, // 85% used
		DisableHysteresis:  true,
		Probe: func(string) (resourceguard.DiskStat, error) {
			diskMu.Lock()
			a := diskAvail
			diskMu.Unlock()
			return resourceguard.DiskStat{TotalBytes: diskTotal, AvailableBytes: a, FreeBytes: a}, nil
		},
	})
	shardGuard := resourceguard.New(resourceguard.Options{DiskGuard: diskGuard})

	shardSrv := httptest.NewServer(gatewayruntime.NewObservabilityHandler(gatewayruntime.ObservabilitySource{
		Alive: func() bool { return true },
		Ready: func() (bool, string) { return true, "" },
		ResourceGuard: func() resourceguard.Snapshot {
			diskMu.Lock()
			g := shardGuard
			diskMu.Unlock()
			g.MaybeRefresh()
			return g.Snapshot()
		},
		DiskGuard: func() *resourceguard.DiskSpaceGuard {
			diskMu.Lock()
			dg := diskGuard
			diskMu.Unlock()
			dg.MaybeRefresh()
			return dg
		},
	}))
	defer shardSrv.Close()

	runDoctor := func() (int, DoctorReport, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := runClusterDoctorTo([]string{
			"--gateways", gwURL,
			"--shards", shardSrv.URL,
			"--timeout", "3s",
			"--json",
		}, &stdout, &stderr)
		var rep DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
			t.Fatalf("doctor invalid JSON (exit=%d, stderr=%q): %v\nstdout:\n%s", code, stderr.String(), err, stdout.String())
		}
		return code, rep, stdout.String()
	}

	findFinding := func(rep DoctorReport, check, target string) (DoctorFinding, bool) {
		for _, f := range rep.Findings {
			if f.Check == check && f.Target == target {
				return f, true
			}
		}
		return DoctorFinding{}, false
	}

	// --- Scenario 1: Healthy live gateway + shard -> Exit 0 (DoctorOK) ---
	code, rep, raw := runDoctor()
	if code != 0 || rep.Overall != DoctorOK || rep.Counts.Warn != 0 || rep.Counts.Crit != 0 {
		t.Fatalf("healthy live cluster: exit=%d overall=%s counts=%+v\n%s", code, rep.Overall, rep.Counts, raw)
	}

	// --- Scenario 2: Shard enters DiskTierSoftPressure (88% used) -> Exit 1 (DoctorWARN) ---
	diskMu.Lock()
	diskAvail = uint64(12) << 30 // 88% used -> soft_pressure
	diskMu.Unlock()
	diskGuard.Refresh()
	if err := shardGuard.AdmitWriteClass(resourceguard.WriteClassBulk); !errors.Is(err, resourceguard.ErrDiskSoftPressure) {
		t.Fatalf("expected ErrDiskSoftPressure on bulk write, got %v", err)
	}
	if err := shardGuard.AdmitWriteClass(resourceguard.WriteClassCritical); err != nil {
		t.Fatalf("critical write must succeed in soft pressure, got %v", err)
	}

	code, rep, raw = runDoctor()
	if code != 1 || rep.Overall != DoctorWARN {
		t.Fatalf("soft pressure live cluster: exit=%d overall=%s, want exit=1 WARN\n%s", code, rep.Overall, raw)
	}
	f, ok := findFinding(rep, "memory_pagecache", shardSrv.URL)
	if !ok || f.Status != DoctorWARN || !strings.Contains(f.Detail, "soft_pressure") {
		t.Fatalf("expected WARN soft_pressure finding for shard, got ok=%v finding=%+v", ok, f)
	}

	// --- Scenario 3: Shard enters DiskTierHardReserve (95% used) -> Exit 2 (DoctorCRIT) ---
	diskMu.Lock()
	diskAvail = uint64(5) << 30 // 95% used -> hard_reserve
	diskMu.Unlock()
	diskGuard.Refresh()
	if err := shardGuard.AdmitWrite(); !errors.Is(err, resourceguard.ErrDiskHardReserve) {
		t.Fatalf("expected ErrDiskHardReserve on user write, got %v", err)
	}
	if err := shardGuard.AdmitWriteClass(resourceguard.WriteClassCritical); err != nil {
		t.Fatalf("critical write must succeed in hard reserve, got %v", err)
	}

	code, rep, raw = runDoctor()
	if code != 2 || rep.Overall != DoctorCRIT {
		t.Fatalf("hard reserve live cluster: exit=%d overall=%s, want exit=2 CRIT\n%s", code, rep.Overall, raw)
	}
	f, ok = findFinding(rep, "memory_pagecache", shardSrv.URL)
	if !ok || f.Status != DoctorCRIT || !strings.Contains(f.Detail, "hard_reserve") {
		t.Fatalf("expected CRIT hard_reserve finding for shard, got ok=%v finding=%+v", ok, f)
	}

	// --- Scenario 4: Shard recovers to Normal (40% used); Gateway slow query -> WARN, stuck tx -> CRIT ---
	// Reset shard to a fresh clean normal DiskSpaceGuard (0 rejections) to isolate gateway query checks.
	diskMu.Lock()
	diskAvail = uint64(60) << 30
	diskMu.Unlock()
	freshDG := resourceguard.NewDiskSpaceGuard(resourceguard.DiskSpaceOptions{
		Paths:              []string{"/var/lib/vibedb/shard-1"},
		HardReserveBytes:   256 << 20,
		SoftReserveBytes:   512 << 20,
		HardReservePercent: 8,
		SoftReservePercent: 15,
		DisableHysteresis:  true,
		Probe: func(string) (resourceguard.DiskStat, error) {
			diskMu.Lock()
			a := diskAvail
			diskMu.Unlock()
			return resourceguard.DiskStat{TotalBytes: diskTotal, AvailableBytes: a, FreeBytes: a}, nil
		},
	})
	freshSG := resourceguard.New(resourceguard.Options{DiskGuard: freshDG})
	diskMu.Lock()
	diskGuard = freshDG
	shardGuard = freshSG
	diskMu.Unlock()

	// Slow query on live gateway (mean 7s >= default 5s slow-tx-warn) -> Exit 1 WARN.
	gw.RecordQueryStat("prod", "analytics", "SELECT count(*) FROM huge_events WHERE day = 42", 7*time.Second, 1, nil)
	code, rep, raw = runDoctor()
	if code != 1 || rep.Overall != DoctorWARN {
		t.Fatalf("slow query live cluster: exit=%d overall=%s, want exit=1 WARN\n%s", code, rep.Overall, raw)
	}
	qf, ok := findFinding(rep, "query_health", gwURL)
	if !ok || qf.Status != DoctorWARN || !strings.Contains(qf.Detail, "slow fingerprint") {
		t.Fatalf("expected WARN query_health slow fingerprint, got ok=%v finding=%+v", ok, qf)
	}

	// Stuck idle-in-transaction session on live gateway (45s >= default 30s slow-tx-crit) -> Exit 2 CRIT.
	gw.ActivityTracker().Upsert(statstatements.ActivityEntry{
		PID:       555,
		User:      "migrator",
		State:     "idle in transaction",
		Query:     "BEGIN; ALTER TABLE orders ...",
		TxAgeMs:   45_000,
		WaitEvent: "ClientRead",
	})
	code, rep, raw = runDoctor()
	if code != 2 || rep.Overall != DoctorCRIT {
		t.Fatalf("stuck tx live cluster: exit=%d overall=%s, want exit=2 CRIT\n%s", code, rep.Overall, raw)
	}
	qf, ok = findFinding(rep, "query_health", gwURL)
	if !ok || qf.Status != DoctorCRIT || !strings.Contains(qf.Detail, "pid=555") {
		t.Fatalf("expected CRIT query_health stuck tx pid=555, got ok=%v finding=%+v", ok, qf)
	}
}
