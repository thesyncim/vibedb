package resourceguard

import (
	"runtime/debug"
	"runtime/metrics"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storemem"
)

// newSteadyStateGuard returns a guard whose interval never elapses inside a
// benchmark, so AdmitRead and AdmitWrite exercise only the cached fast path.
func newSteadyStateGuard() *Guard {
	return New(Options{
		MaxMemoryBytes:   1 << 40,
		DiskPath:         "/",
		MinFreeDiskBytes: 1,
		SampleInterval:   time.Hour,
		sampleMemory:     func() uint64 { return 1 << 20 },
		sampleDisk:       func(string) (uint64, error) { return 1 << 30, nil },
	})
}

func TestGuardAdmitFastPathAllocatesNothing(t *testing.T) {
	g := newSteadyStateGuard()
	if allocs := testing.AllocsPerRun(1000, func() {
		if g.AdmitRead() != nil || g.AdmitWrite() != nil {
			t.Fatal("steady-state guard rejected")
		}
	}); allocs != 0 {
		t.Fatalf("Admit fast path allocations = %v, want 0", allocs)
	}
}

func TestDefaultMemorySampleIncludesOffHeapArenas(t *testing.T) {
	base := OffHeapMappedBytes()
	block, err := storemem.Allocate(64 << 20)
	if err != nil {
		t.Fatal(err)
	}
	defer block.Close()
	want := uint64(0)
	if block.OutsideHeap() {
		want = uint64(cap(block.Bytes()))
	}
	if got := OffHeapMappedBytes() - base; got != want {
		t.Fatalf("off-heap delta = %d, want %d", got, want)
	}
	if sample := portableMemoryBytes(new([2]metrics.Sample)); sample < OffHeapMappedBytes() || sample < want {
		t.Fatalf("memory sample %d omits %d off-heap bytes", sample, OffHeapMappedBytes())
	}
	if allocs := testing.AllocsPerRun(100, func() { _ = OffHeapMappedBytes() }); allocs != 0 {
		t.Fatalf("OffHeapMappedBytes allocations = %v, want 0", allocs)
	}
}

var releasedSampleSink [][]byte

// A sample that included heap/released pages would be a high-water mark: a
// guard tripped by a transient peak would stay tripped after the garbage is
// collected and scavenged.
func TestDefaultMemorySampleFallsAfterHeapRelease(t *testing.T) {
	const chunks = 256
	for range chunks {
		releasedSampleSink = append(releasedSampleSink, make([]byte, 1<<20))
	}
	peak := portableMemoryBytes(new([2]metrics.Sample))
	releasedSampleSink = nil
	debug.FreeOSMemory()
	after := portableMemoryBytes(new([2]metrics.Sample))
	if after+chunks/2<<20 > peak {
		t.Fatalf("sample after release = %d MiB, peak %d MiB: released heap still counted", after>>20, peak>>20)
	}
}

func BenchmarkGuardAdmitRead(b *testing.B) {
	g := newSteadyStateGuard()
	b.ReportAllocs()
	for b.Loop() {
		if g.AdmitRead() != nil {
			b.Fatal("rejected")
		}
	}
}

func BenchmarkGuardAdmitWrite(b *testing.B) {
	g := newSteadyStateGuard()
	b.ReportAllocs()
	for b.Loop() {
		if g.AdmitWrite() != nil {
			b.Fatal("rejected")
		}
	}
}

func BenchmarkGuardAdmitReadParallel64(b *testing.B) {
	g := newSteadyStateGuard()
	b.ReportAllocs()
	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if g.AdmitRead() != nil {
				b.Error("rejected")
				return
			}
		}
	})
}

func BenchmarkGuardAdmitWriteParallel64(b *testing.B) {
	g := newSteadyStateGuard()
	b.ReportAllocs()
	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if g.AdmitWrite() != nil {
				b.Error("rejected")
				return
			}
		}
	})
}
