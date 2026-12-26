package processprofile

import (
	"os"
	"path/filepath"
	"testing"
)

func TestStartFromEnvDisabledWhenUnset(t *testing.T) {
	t.Setenv("VIBEDB_PROFILE_DIRECTORY", "")
	stop, err := StartFromEnv("unit")
	if err != nil {
		t.Fatalf("StartFromEnv: %v", err)
	}
	stop()
	stop()
}

func TestStartFromEnvValidationErrors(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("VIBEDB_PROFILE_DIRECTORY", dir)
	for _, bad := range []string{"notaduration", "500ms", "5m1s"} {
		t.Setenv("VIBEDB_PROFILE_DURATION", bad)
		if _, err := StartFromEnv("unit"); err == nil {
			t.Fatalf("duration %q: expected error, got nil", bad)
		}
	}

	t.Setenv("VIBEDB_PROFILE_DURATION", "1s")
	t.Setenv("VIBEDB_PROFILE_DIRECTORY", filepath.Join(dir, "missing"))
	if _, err := StartFromEnv("unit"); err == nil {
		t.Fatal("missing directory: expected error, got nil")
	}

	filePath := filepath.Join(dir, "not-a-dir")
	if err := os.WriteFile(filePath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VIBEDB_PROFILE_DIRECTORY", filePath)
	if _, err := StartFromEnv("unit"); err == nil {
		t.Fatal("file path: expected error, got nil")
	}
}

func TestStartFromEnvWritesAndStopsIdempotently(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("VIBEDB_PROFILE_DIRECTORY", dir)
	t.Setenv("VIBEDB_PROFILE_DURATION", "1s")
	stop, err := StartFromEnv("smoke")
	if err != nil {
		t.Fatalf("StartFromEnv: %v", err)
	}
	stop()
	stop()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var hasCPU, hasTrace bool
	for _, e := range entries {
		switch filepath.Ext(e.Name()) {
		case ".pprof":
			hasCPU = true
		case ".trace":
			hasTrace = true
		}
	}
	if !hasCPU || !hasTrace {
		t.Fatalf("expected .pprof and .trace outputs, got %v", entries)
	}
}
