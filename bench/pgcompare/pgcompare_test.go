package pgcompare

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestFormatComparisonTable(t *testing.T) {
	vibe := EngineReport{
		Engine: "vibedb",
		Metrics: []Metric{
			{Name: "Point SELECT", Unit: "us/op", Value: 50, Rows: 1},
			{Name: "INSERT", Unit: "ops/s", Value: 2000, Rows: 100, Higher: true},
		},
		DataDirKB: 2048,
		PeakRSSKB: 32768,
	}
	pg := EngineReport{
		Engine: "postgres",
		Metrics: []Metric{
			{Name: "Point SELECT", Unit: "us/op", Value: 100, Rows: 1},
			{Name: "INSERT", Unit: "ops/s", Value: 1000, Rows: 100, Higher: true},
		},
		DataDirKB: 8192,
		PeakRSSKB: 65536,
	}
	tbl := FormatComparisonTable(vibe, pg)
	for _, want := range []string{"| Point SELECT |", "2.00x", "| INSERT |", "4.00x smaller", "2.00x smaller"} {
		if !strings.Contains(tbl, want) {
			t.Fatalf("table missing %q:\n%s", want, tbl)
		}
	}
}

func TestPGCompareHelpers(t *testing.T) {
	if string(appendInt(nil, 0)) != "0" {
		t.Fatalf("appendInt(0) mismatch")
	}
	if string(appendInt(nil, 123456)) != "123456" {
		t.Fatalf("appendInt(123456) mismatch")
	}
	if n, ok := ParseRowCountSuffix("INSERT 0 42"); !ok || n != 42 {
		t.Fatalf("ParseRowCountSuffix got (%d, %v), want (42, true)", n, ok)
	}
}

func TestPGCompareLive(t *testing.T) {
	if _, _, err := FindPostgresBinaries(); errors.Is(err, ErrPostgresNotFound) {
		t.Skip("postgres/initdb not found in PATH")
	}
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	tmpDir := t.TempDir()
	vibeBin := filepath.Join(tmpDir, "vibesrv")
	if err := BuildVibeServerBinary(repoRoot, vibeBin); err != nil {
		t.Fatal(err)
	}

	cfg := Config{
		Items:     1000,
		Groups:    50,
		Orders:    2000,
		OLTPIters: 100,
		OLAPIters: 10,
		FTSIters:  10,
		WriteOps:  25,
	}

	run := func(name string, start func() (*ServerProcess, error)) EngineReport {
		t.Helper()
		srv, err := start()
		if err != nil {
			t.Fatalf("%s start: %v", name, err)
		}
		client, err := DialPG(srv.Addr, srv.User, srv.Database, 5*time.Second)
		if err != nil {
			_ = srv.Stop()
			t.Fatalf("%s dial: %v", name, err)
		}
		metrics, runErr := SeedAndBenchmark(name, client, cfg)
		_ = client.Close()
		_ = srv.Stop()
		if runErr != nil {
			t.Fatalf("%s benchmark: %v", name, runErr)
		}
		sizeKB, _ := DirSizeKB(srv.DataDir)
		return EngineReport{
			Engine:    name,
			Metrics:   metrics,
			DataDirKB: sizeKB,
			PeakRSSKB: srv.PeakRSSKB(),
		}
	}

	vibeRep := run("vibedb", func() (*ServerProcess, error) {
		return StartVibeDBServer(vibeBin, tmpDir)
	})
	pgRep := run("postgres", func() (*ServerProcess, error) {
		return StartNativePostgres(tmpDir)
	})

	// Verify exact row-count parity across every workload.
	for i := range vibeRep.Metrics {
		if vibeRep.Metrics[i].Rows != pgRep.Metrics[i].Rows {
			t.Errorf("parity mismatch on %s: vibedb=%d pg=%d",
				vibeRep.Metrics[i].Name, vibeRep.Metrics[i].Rows, pgRep.Metrics[i].Rows)
		}
	}
	t.Log("\n" + FormatComparisonTable(vibeRep, pgRep))
}
