package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rf3bench"
)

func TestExecuteFaultRunRequiresExactPassNotSkip(t *testing.T) {
	t.Setenv("VIBEDB_RF3CHAOS_HELPER", "pass")
	passed := executeFaultRun(os.Args[0], 1, 10*time.Second)
	if !passed.run.Passed || !passed.run.ExactRun || passed.run.ExitCode != 0 ||
		passed.run.OutputBytes == 0 || passed.run.OutputSHA256 == ([32]byte{}) {
		t.Fatalf("passing helper outcome = %+v", passed.run)
	}

	t.Setenv("VIBEDB_RF3CHAOS_HELPER", "skip")
	skipped := executeFaultRun(os.Args[0], 2, 10*time.Second)
	if skipped.run.Passed || !skipped.run.ExactRun || skipped.run.ExitCode != 0 {
		t.Fatalf("skipped helper outcome = %+v", skipped.run)
	}

	t.Setenv("VIBEDB_RF3CHAOS_HELPER", "noqual")
	missing := executeFaultRun(os.Args[0], 3, 10*time.Second)
	if missing.run.Passed || !missing.run.ExactRun || missing.run.QualificationExact || missing.run.ExitCode != 0 {
		t.Fatalf("missing-qualification helper outcome = %+v", missing.run)
	}
}

// This deliberately matches the shipped harness name. executeFaultRun starts a
// fresh copy of this test binary, and the Go test driver's own verbose markers
// prove that exact-test detection cannot confuse a successful process with a
// skipped qualification.
func TestServeRF3ShippedFaultHarness(t *testing.T) {
	switch os.Getenv("VIBEDB_RF3CHAOS_HELPER") {
	case "pass":
		writeHelperQualification(t)
		return
	case "skip":
		t.Skip("qualification unavailable")
	case "noqual":
		return
	}
}

func writeHelperQualification(t *testing.T) {
	t.Helper()
	path := os.Getenv(rf3bench.QualificationPathEnvironment)
	if path == "" {
		t.Fatal("qualification result path missing")
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	q := rf3bench.Qualification{
		KillBeforeRequestCuts: 1, KillAdmissionResponseCuts: 1, KillAfterApplyResponseCuts: 1,
		AsymmetricPartitionLoops: rf3bench.RequiredAsymmetricPartitionLoops, AsymmetricRejectedConnections: 1,
		WaiterWaves:       rf3bench.RequiredWaiterWaves,
		WaiterCalls:       rf3bench.RequiredWaiterWaves * rf3bench.RequiredWaiterCallsPerWave,
		WaiterCompletions: 1, WaiterRefusals: rf3bench.RequiredWaiterWaves*rf3bench.RequiredWaiterCallsPerWave - 1,
		WaiterReuseCompletions: rf3bench.RequiredWaiterWaves,
		WALBaselineBytes:       1, WALFinalBytes: 2, WALGrowthBytes: 1, WALGrowthBoundBytes: rf3bench.WALGrowthBoundBytes,
		WaiterRSSBaselineBytes: 1, WaiterRSSPeakBytes: 2, WaiterRSSGrowthBytes: 1, WaiterRSSGrowthBoundBytes: rf3bench.WaiterRSSGrowthBoundBytes,
		LostResponseApplied: 1, AckOutcome: 1,
	}
	if err = rf3bench.WriteQualificationTSV(file, q); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err = file.Sync(); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(fmt.Errorf("close qualification: %w", err))
	}
}

func TestSoakCLIDispatchAndFlagParsing(t *testing.T) {
	subArgs, ok := isSoakInvocation([]string{"soak", "--duration=2m", "--ranges=64", "--workers=12", "--seed=0x1234"})
	if !ok {
		t.Fatal("expected soak subcommand detection")
	}
	opt, err := parseSoakFlags(subArgs)
	if err != nil {
		t.Fatalf("parseSoakFlags(subcommand): %v", err)
	}
	if opt.duration != 2*time.Minute || opt.ranges != 64 || opt.workers != 12 ||
		opt.maxDiskGrowthMB != 512 || !opt.enableENOSPCFault {
		t.Fatalf("unexpected subcommand opts: %+v", opt)
	}
	seed, err := parseSoakSeed(opt.seedRaw)
	if err != nil || seed != 0x1234 {
		t.Fatalf("parseSoakSeed(0x1234) = %#x, %v", seed, err)
	}

	modeArgs, ok := isSoakInvocation([]string{
		"--mode=soak", "--duration=30s", "--ranges=50",
		"--fault-interval=5s", "--backup-interval=20s",
		"--max-heap-growth-mb=128", "--max-disk-growth-mb=256",
		"--max-disk-amp-ratio=12.5", "--max-goroutine-growth=32",
		"--enable-enospc-fault=false",
		"--report-json=/tmp/r.json", "--report-md=/tmp/r.md",
	})
	if !ok {
		t.Fatal("expected --mode=soak detection")
	}
	opt2, err := parseSoakFlags(modeArgs)
	if err != nil {
		t.Fatalf("parseSoakFlags(--mode=soak): %v", err)
	}
	if opt2.duration != 30*time.Second || opt2.ranges != 50 || opt2.faultInterval != 5*time.Second ||
		opt2.backupInterval != 20*time.Second || opt2.maxHeapGrowthMB != 128 ||
		opt2.maxDiskGrowthMB != 256 || opt2.maxDiskAmpRatio != 12.5 ||
		opt2.maxGoroutineGrowth != 32 || opt2.enableENOSPCFault ||
		opt2.reportJSON != "/tmp/r.json" || opt2.reportMD != "/tmp/r.md" {
		t.Fatalf("unexpected mode=soak opts: %+v", opt2)
	}
	for _, kind := range soakFaultMatrix(false) {
		if kind == rf3bench.FaultDiskPressureENOSPC {
			t.Fatalf("soakFaultMatrix(false) unexpectedly included %q", kind)
		}
	}

	if _, ok := isSoakInvocation([]string{"-output", "/tmp/x.tsv", "-runs", "1"}); ok {
		t.Fatal("existing chaos flags were misclassified as soak")
	}

	dir := t.TempDir()
	jsonPath := filepath.Join(dir, "soak.json")
	mdPath := filepath.Join(dir, "soak.md")
	cfg, err := rf3bench.DefaultSoakConfig().Normalize()
	if err != nil {
		t.Fatal(err)
	}
	rep := &rf3bench.SoakReport{
		SchemaVersion: rf3bench.SoakReportSchemaVersion,
		Config:        cfg,
		InitialRanges: 16,
		FinalRanges:   18,
		Passed:        true,
	}
	if err := writeSoakReports(rep, jsonPath, mdPath); err != nil {
		t.Fatalf("writeSoakReports: %v", err)
	}
	jsonBytes, err := os.ReadFile(jsonPath)
	if err != nil || !strings.Contains(string(jsonBytes), `"final_ranges": 18`) {
		t.Fatalf("json report = %q, %v", string(jsonBytes), err)
	}
	mdBytes, err := os.ReadFile(mdPath)
	if err != nil ||
		!strings.Contains(string(mdBytes), "VibeDB RF3 Multi-Range Chaos & Soak Report (PASS)") ||
		!strings.Contains(string(mdBytes), "## Space-Amplification & Reclamation Watchdog") ||
		!strings.Contains(string(mdBytes), "## ENOSPC & Torn-WAL Durability Survivability") {
		t.Fatalf("md report = %q, %v", string(mdBytes), err)
	}
}
