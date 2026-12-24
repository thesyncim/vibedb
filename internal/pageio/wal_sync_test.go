package pageio

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestWALSyncMethodParseDefaultAndRoundTrip(t *testing.T) {
	prev := EffectiveWALSyncMethod()
	t.Cleanup(func() { _ = SetDefaultWALSyncMethod(prev) })

	if runtime.GOOS == "linux" {
		if got := DefaultWALSyncMethod(); got != WALSyncFdatasync {
			t.Fatalf("linux default = %v, want fdatasync", got)
		}
	} else {
		if got := DefaultWALSyncMethod(); got != WALSyncFsync {
			t.Fatalf("%s default = %v, want fsync", runtime.GOOS, got)
		}
	}

	cases := []struct {
		in   string
		want WALSyncMethod
		str  string
	}{
		{"", WALSyncAuto, DefaultWALSyncMethod().String()},
		{"auto", WALSyncAuto, DefaultWALSyncMethod().String()},
		{"AUTO", WALSyncAuto, DefaultWALSyncMethod().String()},
		{"fsync", WALSyncFsync, "fsync"},
		{" FDATASYNC ", WALSyncFdatasync, "fdatasync"},
		{"fsync_writethrough", WALSyncFsyncWritethrough, "fsync_writethrough"},
	}
	for _, tc := range cases {
		m, err := ParseWALSyncMethod(tc.in)
		if err != nil {
			t.Fatalf("ParseWALSyncMethod(%q): %v", tc.in, err)
		}
		if m != tc.want {
			t.Fatalf("ParseWALSyncMethod(%q) = %v, want %v", tc.in, m, tc.want)
		}
		if s := m.String(); s != tc.str {
			t.Fatalf("WALSyncMethod(%v).String() = %q, want %q", m, s, tc.str)
		}
	}

	if _, err := ParseWALSyncMethod("bogus"); err == nil {
		t.Fatal("expected error for invalid wal_sync_method")
	}
	if err := SetDefaultWALSyncMethod(WALSyncMethod(99)); err == nil {
		t.Fatal("expected error for unknown enum value")
	}

	f, err := os.Create(filepath.Join(t.TempDir(), "sync.bin"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write([]byte("sync-test")); err != nil {
		t.Fatal(err)
	}
	for _, m := range []WALSyncMethod{WALSyncAuto, WALSyncFsync, WALSyncFdatasync, WALSyncFsyncWritethrough} {
		if err := SetDefaultWALSyncMethod(m); err != nil {
			t.Fatal(err)
		}
		if err := DataSync(f); err != nil {
			t.Fatalf("DataSync(%s): %v", m, err)
		}
	}
	if err := FullSync(f); err != nil {
		t.Fatalf("FullSync: %v", err)
	}
}
