package main

import (
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestParseCgroupIOStat(t *testing.T) {
	raw := `254:0 rbytes=1048576 wbytes=2097152 rios=10 wios=20 dbytes=4096 dios=1
8:0 rbytes=524288 wbytes=1048576 rios=5 wios=15 dbytes=0 dios=0
`
	stat, devices, err := parseCgroupIOStat(raw)
	if err != nil {
		t.Fatalf("parseCgroupIOStat: %v", err)
	}
	if devices != 2 {
		t.Fatalf("devices = %d, want 2", devices)
	}
	if stat.RBytes != 1572864 || stat.WBytes != 3145728 || stat.RIOS != 15 || stat.WIOS != 35 || stat.DBytes != 4096 || stat.DIOS != 1 {
		t.Fatalf("unexpected stat: %+v", stat)
	}
}

func TestParseCgroupIOStatEmptyAndMalformed(t *testing.T) {
	stat, devices, err := parseCgroupIOStat("\n  \n")
	if err != nil || devices != 0 || stat != (cgroupIOStat{}) {
		t.Fatalf("empty input: stat=%+v devices=%d err=%v", stat, devices, err)
	}
	if _, _, err := parseCgroupIOStat("254:0 rbytes=notanint\n"); err == nil {
		t.Fatalf("expected error for malformed io.stat")
	}
}

func TestReadCgroupIOStat(t *testing.T) {
	if _, ok, err := readCgroupIOStat(filepath.Join(t.TempDir(), "missing")); ok || err == nil {
		t.Fatalf("expected missing file to return ok=false, err!=nil")
	}
	path := filepath.Join(t.TempDir(), "io.stat")
	if err := os.WriteFile(path, []byte("254:0 rbytes=100 wbytes=200 rios=1 wios=2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	stat, ok, err := readCgroupIOStat(path)
	if err != nil || !ok {
		t.Fatalf("readCgroupIOStat: ok=%v err=%v", ok, err)
	}
	if stat.RBytes != 100 || stat.WBytes != 200 || stat.RIOS != 1 || stat.WIOS != 2 {
		t.Fatalf("unexpected stat: %+v", stat)
	}
}

func TestBuildIOBracketWriteAmplificationAndDerivedMetrics(t *testing.T) {
	before := ioSample{
		Available: true,
		Source:    "cgroup_v2_io_stat",
		Cgroup:    cgroupIOStat{RBytes: 1024 * 1024, WBytes: 2 * 1024 * 1024, RIOS: 100, WIOS: 200},
		EngineMetrics: map[string]float64{
			"rocksdb.flushes": 2,
		},
	}
	after := ioSample{
		Available: true,
		Source:    "cgroup_v2_io_stat",
		Cgroup:    cgroupIOStat{RBytes: 3 * 1024 * 1024, WBytes: 10 * 1024 * 1024, RIOS: 300, WIOS: 1200},
		EngineMetrics: map[string]float64{
			"rocksdb.flushes": 5,
		},
	}
	// 2 seconds elapsed, 500 committed ops (all writes), logical row bytes = 500 * 284 = 142000
	b := buildIOBracket(before, after, 2_000_000_000, 500, 500, 142000, 4000, nil)
	if !b.Available {
		t.Fatalf("expected available bracket")
	}
	if b.Delta.RBytes != 2*1024*1024 || b.Delta.WBytes != 8*1024*1024 || b.Delta.RIOS != 200 || b.Delta.WIOS != 1000 {
		t.Fatalf("unexpected delta: %+v", b.Delta)
	}
	if math.Abs(b.ReadIOPS-100) > 1e-9 || math.Abs(b.WriteIOPS-500) > 1e-9 {
		t.Fatalf("unexpected IOPS: read=%v write=%v", b.ReadIOPS, b.WriteIOPS)
	}
	if math.Abs(b.ReadMBPerSec-1.0) > 1e-9 || math.Abs(b.WriteMBPerSec-4.0) > 1e-9 {
		t.Fatalf("unexpected MB/s: read=%v write=%v", b.ReadMBPerSec, b.WriteMBPerSec)
	}
	if math.Abs(b.WriteIOsPerOp-2.0) > 1e-9 {
		t.Fatalf("unexpected WriteIOsPerOp: %v", b.WriteIOsPerOp)
	}
	wantWA := float64(8*1024*1024) / 142000.0
	if b.WriteAmplification == nil || math.Abs(*b.WriteAmplification-wantWA) > 1e-9 {
		t.Fatalf("WriteAmplification = %v, want %v", b.WriteAmplification, wantWA)
	}
	if b.EngineMetricsDelta["rocksdb.flushes"] != 3 {
		t.Fatalf("expected rocksdb.flushes delta 3, got %v", b.EngineMetricsDelta)
	}
}

func TestBuildIOBracketReadOnlyHasNilWriteAmplification(t *testing.T) {
	before := ioSample{Available: true, Source: "cgroup_v2_io_stat"}
	after := ioSample{Available: true, Source: "cgroup_v2_io_stat", Cgroup: cgroupIOStat{RBytes: 4096, RIOS: 1}}
	b := buildIOBracket(before, after, 1_000_000_000, 100, 0, 0, 0, nil)
	if b.WriteAmplification != nil {
		t.Fatalf("expected nil WriteAmplification for read-only workload, got %v", *b.WriteAmplification)
	}
}

func TestCommittedWriteStatsMixedWorkload(t *testing.T) {
	c := config{indexes: indexModeNone}
	out := result{
		Workload:      "mixed_read_update",
		SuccessfulOps: 4,
		Samples: []sample{
			{Operation: "point_hit"},
			{Operation: "update_existing"},
			{Operation: "update_existing", Error: "failed"},
			{Operation: "update_existing"},
		},
	}
	writes, rowBytes, deltaBytes := committedWriteStats(c, out)
	if writes != 2 {
		t.Fatalf("writes = %d, want 2", writes)
	}
	if rowBytes != 2*logicalRowBytes(c) || deltaBytes != 16 {
		t.Fatalf("rowBytes=%d deltaBytes=%d", rowBytes, deltaBytes)
	}
}
