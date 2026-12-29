package resourceguard

import (
	"errors"
	"testing"
)

func TestAdmitSchemaChangeAtHardReserve(t *testing.T) {
	free := uint64(100 << 30)
	disk := NewDiskSpaceGuard(DiskSpaceOptions{
		Paths:             []string{"/data"},
		HardReserveBytes:  8 << 30,
		SoftReserveBytes:  16 << 30,
		DisableHysteresis: true,
		Probe: func(string) (DiskStat, error) {
			return DiskStat{TotalBytes: 100 << 30, AvailableBytes: free, FreeBytes: free}, nil
		},
	})
	guard := New(Options{DiskGuard: disk})
	for _, intent := range []SpaceIntent{SpaceConsuming, SpaceFreeing, SpaceCleanup} {
		if err := guard.AdmitSchemaChange(intent); err != nil {
			t.Fatalf("normal tier %s: %v", intent, err)
		}
	}
	free = 1 << 30
	disk.Refresh()
	if err := guard.AdmitWrite(); !errors.Is(err, ErrDiskHardReserve) {
		t.Fatalf("data write at hard reserve: %v", err)
	}
	if err := guard.AdmitSchemaChange(SpaceConsuming); !errors.Is(err, ErrDiskHardReserve) {
		t.Fatalf("consuming DDL at hard reserve: %v", err)
	}
	for _, intent := range []SpaceIntent{SpaceFreeing, SpaceCleanup} {
		if err := guard.AdmitSchemaChange(intent); err != nil {
			t.Fatalf("%s DDL at hard reserve: %v", intent, err)
		}
	}
	var nilGuard *Guard
	if err := nilGuard.AdmitSchemaChange(SpaceConsuming); err != nil {
		t.Fatalf("nil guard: %v", err)
	}
}

func TestNodeDiskSpaceOptions(t *testing.T) {
	opts, ok := NodeDiskSpaceOptions([]string{"/d"}, 85, 92, 256<<20, 0)
	if !ok || opts.HardReservePercent != 8 || opts.SoftReservePercent != 15 ||
		opts.HardReserveBytes != 256<<20 || opts.SoftReserveBytes != 512<<20 {
		t.Fatalf("defaults: %+v %t", opts, ok)
	}
	if _, ok := NodeDiskSpaceOptions([]string{"/d"}, 0, 0, 0, 0); ok {
		t.Fatal("disabled thresholds enabled a guard")
	}
	if _, ok := NodeDiskSpaceOptions(nil, 85, 92, 1, 0); ok {
		t.Fatal("no paths enabled a guard")
	}
}
