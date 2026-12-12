package main

import (
	"flag"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/resourceguard"
)

func TestRF3ListenerSocketDemand(t *testing.T) {
	manifest := rf3Manifest{}
	manifest.ReplicaControl.MaxSourceConcurrent = 4
	base := []resourceguard.FDDemand{
		{Name: "RF3 peer streams", Count: rf3MinInboundStreams},
		{Name: "RF3 control connections", Count: rf3ControlMaxConnections},
		{Name: "RF3 snapshot connections", Count: 4},
	}
	if got := rf3ListenerSocketDemand(manifest, 2, false, nil); !reflect.DeepEqual(got, base) {
		t.Fatalf("shard-only fenced demand = %+v", got)
	}
	got := rf3ListenerSocketDemand(manifest, 300, true, &rf3ManifestGateway{MaxConnections: 200, PGListenAddress: "127.0.0.1:5432"})
	want := []resourceguard.FDDemand{
		{Name: "RF3 peer streams", Count: 600},
		base[1], base[2],
		{Name: "RF3 native connections", Count: rf3NativeMaxConnections},
		{Name: "client connections", Count: 200},
		{Name: "PostgreSQL connections", Count: 16},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("serve-node demand = %+v, want %+v", got, want)
	}
}

func TestRF3ResourceFlagsKeepDefaultBehaviourWithoutHostLimit(t *testing.T) {
	if resourceguard.CgroupMemoryLimit() != 0 {
		t.Skip("process runs under a finite cgroup memory limit")
	}
	manifestPath := filepath.Join(t.TempDir(), "serve-rf3.vibejson")
	manifestDir := filepath.Dir(manifestPath)
	for _, test := range []struct {
		args      []string
		guard     bool
		diskGuard bool
		maxMemory uint64
		diskPath  string
	}{
		{args: nil, guard: true, diskGuard: true, diskPath: manifestDir},
		{args: []string{"-max-memory-bytes=0", "-disk-soft-pressure-pct=0", "-disk-hard-reserve-pct=0", "-disk-min-free-bytes=0"}},
		{args: []string{"-max-memory-bytes=1073741824", "-disk-soft-pressure-pct=0", "-disk-hard-reserve-pct=0", "-disk-min-free-bytes=0"}, guard: true, maxMemory: 1 << 30},
		{args: []string{"-max-memory-bytes=1073741824"}, guard: true, diskGuard: true, maxMemory: 1 << 30, diskPath: manifestDir},
		{args: []string{"-min-free-disk-bytes=1"}, guard: true, diskGuard: true, diskPath: manifestDir},
	} {
		fs := flag.NewFlagSet("serve-rf3", flag.ContinueOnError)
		flags := registerRF3ResourceFlags(fs)
		if err := fs.Parse(test.args); err != nil {
			t.Fatal(err)
		}
		// An explicit memory ceiling also installs a Go soft limit; restore
		// the process default afterwards.
		t.Setenv("GOMEMLIMIT", "off")
		guard, plan, diskPath := flags.configure(manifestPath)
		if (guard != nil) != test.guard || (guard != nil && (guard.DiskGuard() != nil) != test.diskGuard) ||
			plan.MaxMemoryBytes != test.maxMemory || plan.Derived ||
			plan.GoMemoryLimitSet || diskPath != test.diskPath {
			t.Fatalf("args %v: guard=%v diskGuard=%v plan=%+v disk=%q", test.args, guard != nil, guard != nil && guard.DiskGuard() != nil, plan, diskPath)
		}
		resourceguard.InstallGuard(nil)
	}
}
