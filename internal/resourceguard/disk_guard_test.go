package resourceguard

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDiskSpaceGuardTierTransitionsHysteresisAndCriticalBypass(t *testing.T) {
	const (
		totalBytes = uint64(10 << 30)  // 10 GiB
		hardBytes  = uint64(1 << 30)   // 1 GiB hard reserve
		softBytes  = uint64(2 << 30)   // 2 GiB soft pressure
		hystBytes  = uint64(128 << 20) // 128 MiB hysteresis
	)
	var dataAvail atomic.Uint64
	var walAvail atomic.Uint64
	dataAvail.Store(5 << 30)
	walAvail.Store(5 << 30)

	var events []DiskPressureEvent
	var reclaims atomic.Int64
	var clock atomic.Int64

	dg := NewDiskSpaceGuard(DiskSpaceOptions{
		Paths:            []string{"/data", "/wal", "/data"}, // duplicate deduplicated
		HardReserveBytes: hardBytes,
		SoftReserveBytes: softBytes,
		HysteresisBytes:  hystBytes,
		SampleInterval:   time.Second,
		now:              clock.Load,
		Probe: func(path string) (DiskStat, error) {
			avail := dataAvail.Load()
			if path == "/wal" {
				avail = walAvail.Load()
			}
			return DiskStat{TotalBytes: totalBytes, AvailableBytes: avail, FreeBytes: avail}, nil
		},
		OnPressure: func(ev DiskPressureEvent) { events = append(events, ev) },
		OnReclaim:  func(DiskPressureEvent) { reclaims.Add(1) },
	})

	if snap := dg.Snapshot(); snap.MonitoredDirs != 2 || snap.Tier != DiskTierNormal {
		t.Fatalf("initial snapshot = %+v", snap)
	}
	if err := dg.AdmitBulkWrite(); err != nil {
		t.Fatalf("bulk write rejected in Normal: %v", err)
	}
	if err := dg.AdmitUserWrite(); err != nil {
		t.Fatalf("user write rejected in Normal: %v", err)
	}
	if err := dg.AdmitCriticalWrite(); err != nil {
		t.Fatalf("critical write rejected in Normal: %v", err)
	}

	// Drop WAL dir into SoftPressure (below 2 GiB, above 1 GiB).
	walAvail.Store(softBytes - 1)
	clock.Add(int64(time.Second))
	if err := dg.AdmitBulkWrite(); !errors.Is(err, ErrDiskSoftPressure) || !errors.Is(err, ErrDiskWatermarkExceeded) || !errors.Is(err, ErrResourceWatermarkExceeded) {
		t.Fatalf("bulk write in SoftPressure = %v, want ErrDiskSoftPressure", err)
	}
	if err := dg.AdmitUserWrite(); err != nil {
		t.Fatalf("user write rejected in SoftPressure: %v", err)
	}
	if err := dg.AdmitCriticalWrite(); err != nil {
		t.Fatalf("critical write rejected in SoftPressure: %v", err)
	}
	if dg.Tier() != DiskTierSoftPressure || reclaims.Load() == 0 {
		t.Fatalf("tier=%v reclaims=%d, want SoftPressure & reclaim triggered", dg.Tier(), reclaims.Load())
	}

	// Recover just above softBytes, still inside hysteresis band: stays SoftPressure.
	walAvail.Store(softBytes + hystBytes/2)
	dg.Refresh()
	if dg.Tier() != DiskTierSoftPressure {
		t.Fatalf("left SoftPressure inside hysteresis band: tier=%v", dg.Tier())
	}

	// Drop data dir into HardReserve (< 1 GiB): reject both bulk & user writes,
	// STILL admit Critical writes (Raft WAL / checkpoints / compaction / deletes).
	dataAvail.Store(hardBytes - 1)
	dg.Refresh()
	if dg.Tier() != DiskTierHardReserve {
		t.Fatalf("tier = %v, want HardReserve", dg.Tier())
	}
	userErr := dg.AdmitUserWrite()
	if !errors.Is(userErr, ErrDiskHardReserve) || !errors.Is(userErr, ErrDiskWatermarkExceeded) {
		t.Fatalf("user write in HardReserve = %v, want ErrDiskHardReserve", userErr)
	}
	var sqlStateErr interface {
		SQLState() string
		Retryable() bool
	}
	if !errors.As(userErr, &sqlStateErr) || sqlStateErr.SQLState() != SQLStateDiskFull || !sqlStateErr.Retryable() {
		t.Fatalf("ErrDiskHardReserve metadata mismatch: %#v", userErr)
	}
	if err := dg.AdmitBulkWrite(); !errors.Is(err, ErrDiskHardReserve) {
		t.Fatalf("bulk write in HardReserve = %v, want ErrDiskHardReserve", err)
	}
	if err := dg.AdmitCriticalWrite(); err != nil {
		t.Fatalf("critical write MUST remain admitted in HardReserve, got: %v", err)
	}

	// Recover data dir just above hardBytes, inside hysteresis band: stays HardReserve.
	dataAvail.Store(hardBytes + hystBytes/2)
	dg.Refresh()
	if dg.Tier() != DiskTierHardReserve {
		t.Fatalf("left HardReserve inside hysteresis band: tier=%v", dg.Tier())
	}

	// Recover both directories past softClearBytes -> returns to Normal.
	dataAvail.Store(softBytes + hystBytes)
	walAvail.Store(softBytes + hystBytes)
	dg.Refresh()
	if dg.Tier() != DiskTierNormal {
		t.Fatalf("did not recover to Normal: tier=%v", dg.Tier())
	}
	if err := dg.AdmitBulkWrite(); err != nil {
		t.Fatalf("bulk write rejected after recovery: %v", err)
	}

	if len(events) != 3 ||
		events[0].Tier != DiskTierSoftPressure || events[0].Path != "/wal" ||
		events[1].Tier != DiskTierHardReserve || events[1].Path != "/data" ||
		events[2].Tier != DiskTierNormal {
		t.Fatalf("unexpected pressure transitions: %+v", events)
	}
}

func TestDiskSpaceGuardPercentageAndRealTempDirProbe(t *testing.T) {
	dir := t.TempDir()
	// Real OS Statfs probe on temp dir with 1-byte hard floor must be Normal.
	dg := NewDiskSpaceGuard(DiskSpaceOptions{
		Paths:            []string{dir},
		HardReserveBytes: 1,
		SoftReserveBytes: 2,
		SampleInterval:   time.Hour,
	})
	if dg.Tier() != DiskTierNormal {
		t.Fatalf("real temp dir tier = %v, want Normal", dg.Tier())
	}
	dirs := dg.DirSnapshots(make([]DiskDirSnapshot, 0, 1))
	if len(dirs) != 1 || !dirs[0].ProbeOK || dirs[0].TotalBytes == 0 || dirs[0].AvailableBytes == 0 {
		t.Fatalf("real temp dir snapshot invalid: %+v", dirs)
	}

	// Percentage-based threshold test (10% hard, 20% soft on a 1000-byte disk).
	var avail atomic.Uint64
	avail.Store(150) // 15%: below 20% soft, above 10% hard
	pctGuard := NewDiskSpaceGuard(DiskSpaceOptions{
		Paths:              []string{"/pct"},
		HardReservePercent: 10,
		SoftReservePercent: 20,
		DisableHysteresis:  true,
		Probe: func(string) (DiskStat, error) {
			a := avail.Load()
			return DiskStat{TotalBytes: 1000, AvailableBytes: a, FreeBytes: a}, nil
		},
	})
	if pctGuard.Tier() != DiskTierSoftPressure {
		t.Fatalf("15%% free tier = %v, want SoftPressure", pctGuard.Tier())
	}
	avail.Store(99) // < 10% hard
	pctGuard.Refresh()
	if pctGuard.Tier() != DiskTierHardReserve {
		t.Fatalf("9.9%% free tier = %v, want HardReserve", pctGuard.Tier())
	}
}

func TestDiskSpaceGuardFailClosedAndPanicSafeHooks(t *testing.T) {
	var fail atomic.Bool
	dg := NewDiskSpaceGuard(DiskSpaceOptions{
		Paths:                  []string{"/vol"},
		HardReserveBytes:       1 << 20,
		SoftReserveBytes:       2 << 20,
		FailClosedOnProbeError: true,
		Probe: func(string) (DiskStat, error) {
			if fail.Load() {
				return DiskStat{}, errors.New("EIO")
			}
			return DiskStat{TotalBytes: 10 << 20, AvailableBytes: 5 << 20}, nil
		},
		OnPressure: func(DiskPressureEvent) { panic("boom pressure") },
		OnReclaim:  func(DiskPressureEvent) { panic("boom reclaim") },
	})
	if dg.Tier() != DiskTierNormal {
		t.Fatalf("initial tier = %v, want Normal", dg.Tier())
	}
	fail.Store(true)
	dg.Refresh()
	if dg.Tier() != DiskTierHardReserve {
		t.Fatalf("fail-closed probe error tier = %v, want HardReserve", dg.Tier())
	}
	if snap := dg.Snapshot(); snap.ProbeErrors != 1 {
		t.Fatalf("ProbeErrors = %d, want 1", snap.ProbeErrors)
	}
	if err := dg.AdmitUserWrite(); !errors.Is(err, ErrDiskHardReserve) {
		t.Fatalf("user write on fail-closed = %v, want ErrDiskHardReserve", err)
	}
	if err := dg.AdmitCriticalWrite(); err != nil {
		t.Fatalf("critical write on fail-closed = %v, want nil", err)
	}
}

func TestGuardIntegratedWithDiskSpaceGuard(t *testing.T) {
	var avail atomic.Uint64
	avail.Store(5 << 30)
	dg := NewDiskSpaceGuard(DiskSpaceOptions{
		Paths:             []string{"/data"},
		HardReserveBytes:  1 << 30,
		SoftReserveBytes:  2 << 30,
		DisableHysteresis: true,
		Probe: func(string) (DiskStat, error) {
			a := avail.Load()
			return DiskStat{TotalBytes: 10 << 30, AvailableBytes: a}, nil
		},
	})
	g := New(Options{
		MaxMemoryBytes: 1 << 40,
		DiskGuard:      dg,
		SampleInterval: time.Hour,
		sampleMemory:   func() uint64 { return 1 << 20 },
	})
	if err := g.AdmitWriteClass(WriteClassBulk); err != nil {
		t.Fatalf("Normal bulk rejected: %v", err)
	}
	avail.Store(1500 << 20) // SoftPressure
	g.Refresh()
	if err := g.AdmitWriteClass(WriteClassBulk); !errors.Is(err, ErrDiskSoftPressure) {
		t.Fatalf("SoftPressure bulk = %v, want ErrDiskSoftPressure", err)
	}
	if err := g.AdmitWrite(); err != nil {
		t.Fatalf("SoftPressure user AdmitWrite rejected: %v", err)
	}
	avail.Store(512 << 20) // HardReserve
	g.Refresh()
	if err := g.AdmitWrite(); !errors.Is(err, ErrDiskHardReserve) {
		t.Fatalf("HardReserve user AdmitWrite = %v, want ErrDiskHardReserve", err)
	}
	if err := g.AdmitWriteClass(WriteClassCritical); err != nil {
		t.Fatalf("HardReserve critical write rejected: %v", err)
	}
	if snap := g.Snapshot(); !snap.DiskTripped || snap.DiskTier != DiskTierHardReserve {
		t.Fatalf("guard snapshot = %+v", snap)
	}
}

func TestDiskSpaceGuardZeroAllocFastPathAndRefresh(t *testing.T) {
	var avail atomic.Uint64
	avail.Store(5 << 30)
	dg := NewDiskSpaceGuard(DiskSpaceOptions{
		Paths:            []string{"/data", "/wal"},
		HardReserveBytes: 1 << 30,
		SoftReserveBytes: 2 << 30,
		SampleInterval:   time.Hour,
		Probe: func(string) (DiskStat, error) {
			a := avail.Load()
			return DiskStat{TotalBytes: 10 << 30, AvailableBytes: a, FreeBytes: a}, nil
		},
	})
	if allocs := testing.AllocsPerRun(1000, func() {
		if dg.AdmitUserWrite() != nil || dg.AdmitBulkWrite() != nil || dg.AdmitCriticalWrite() != nil {
			panic("unexpected reject")
		}
	}); allocs != 0 {
		t.Fatalf("DiskSpaceGuard Admit Normal allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, dg.Refresh); allocs != 0 {
		t.Fatalf("DiskSpaceGuard Refresh allocs = %v, want 0", allocs)
	}

	// Verify rejection paths also allocate nothing!
	avail.Store(512 << 20)
	dg.Refresh()
	if allocs := testing.AllocsPerRun(1000, func() {
		if dg.AdmitUserWrite() == nil || dg.AdmitBulkWrite() == nil || dg.AdmitCriticalWrite() != nil {
			panic("unexpected hard-reserve decision")
		}
	}); allocs != 0 {
		t.Fatalf("DiskSpaceGuard Admit HardReserve allocs = %v, want 0", allocs)
	}

	// Verify DirSnapshots with caller scratch allocates nothing.
	scratch := make([]DiskDirSnapshot, 0, 2)
	if allocs := testing.AllocsPerRun(1000, func() {
		scratch = dg.DirSnapshots(scratch[:0])
	}); allocs != 0 {
		t.Fatalf("DiskSpaceGuard DirSnapshots allocs = %v, want 0", allocs)
	}
}

func TestDiskSpaceGuardConcurrentStress(t *testing.T) {
	var avail atomic.Uint64
	avail.Store(5 << 30)
	var activeReclaims atomic.Int32
	var maxReclaims atomic.Int32
	dg := NewDiskSpaceGuard(DiskSpaceOptions{
		Paths:            []string{"/data", "/wal"},
		HardReserveBytes: 1 << 30,
		SoftReserveBytes: 2 << 30,
		SampleInterval:   time.Millisecond,
		Probe: func(string) (DiskStat, error) {
			a := avail.Load()
			return DiskStat{TotalBytes: 10 << 30, AvailableBytes: a, FreeBytes: a}, nil
		},
		OnReclaim: func(DiskPressureEvent) {
			cur := activeReclaims.Add(1)
			defer activeReclaims.Add(-1)
			for {
				prev := maxReclaims.Load()
				if cur <= prev || maxReclaims.CompareAndSwap(prev, cur) {
					break
				}
			}
		},
	})

	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 200 {
				if id%4 == 0 && j%10 == 0 {
					switch (j / 10) % 3 {
					case 0:
						avail.Store(5 << 30)
					case 1:
						avail.Store(1500 << 20)
					case 2:
						avail.Store(512 << 20)
					}
					dg.Refresh()
				}
				_ = dg.AdmitUserWrite()
				_ = dg.AdmitBulkWrite()
				if err := dg.AdmitCriticalWrite(); err != nil {
					t.Errorf("critical write rejected: %v", err)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	if maxReclaims.Load() > 1 {
		t.Fatalf("reclaim hook ran concurrently (%d), want <= 1", maxReclaims.Load())
	}
}

func BenchmarkDiskSpaceGuardAdmitUser(b *testing.B) {
	dg := NewDiskSpaceGuard(DiskSpaceOptions{
		Paths:            []string{"/data", "/wal"},
		HardReserveBytes: 1 << 30,
		SoftReserveBytes: 2 << 30,
		SampleInterval:   time.Hour,
		Probe: func(string) (DiskStat, error) {
			return DiskStat{TotalBytes: 10 << 30, AvailableBytes: 5 << 30}, nil
		},
	})
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if dg.AdmitUserWrite() != nil {
			b.Fatal("rejected")
		}
	}
}

func BenchmarkDiskSpaceGuardAdmitUserParallel64(b *testing.B) {
	dg := NewDiskSpaceGuard(DiskSpaceOptions{
		Paths:            []string{"/data", "/wal"},
		HardReserveBytes: 1 << 30,
		SoftReserveBytes: 2 << 30,
		SampleInterval:   time.Hour,
		Probe: func(string) (DiskStat, error) {
			return DiskStat{TotalBytes: 10 << 30, AvailableBytes: 5 << 30}, nil
		},
	})
	b.ReportAllocs()
	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if dg.AdmitUserWrite() != nil {
				b.Error("rejected")
				return
			}
		}
	})
}

func TestDiskSpaceGuardProbeErrorPreservesTier(t *testing.T) {
	var clock int64 = 100
	failProbe := false
	dg := NewDiskSpaceGuard(DiskSpaceOptions{
		Paths:            []string{"/data"},
		HardReserveBytes: 2 << 30,
		SoftReserveBytes: 4 << 30,
		SampleInterval:   time.Nanosecond,
		now:              func() int64 { return clock },
		Probe: func(string) (DiskStat, error) {
			if failProbe {
				return DiskStat{}, errors.New("transient statfs error")
			}
			return DiskStat{TotalBytes: 10 << 30, AvailableBytes: 1 << 30}, nil
		},
	})
	if err := dg.AdmitUserWrite(); !errors.Is(err, ErrDiskHardReserve) {
		t.Fatalf("initial hard reserve err = %v, want ErrDiskHardReserve", err)
	}
	failProbe = true
	clock += int64(time.Second)
	if err := dg.AdmitUserWrite(); !errors.Is(err, ErrDiskHardReserve) {
		t.Fatalf("probe-error refresh cleared tier: err = %v, want ErrDiskHardReserve", err)
	}
}
