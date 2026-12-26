package durable

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/tin"
)

func TestTinRCUZeroAllocs(t *testing.T) {
	ix := tin.NewIndex()
	paths := []tinDefSpec{{name: "body"}}
	build := sealTinBuild(&tinSnapshotBuild{
		paths:      paths,
		pathIndex:  buildTinPathIndex(paths),
		pathSlots:  []tinPathSlot{{index: ix}},
		indexCount: 1,
	}, nil)
	if got, err := build.ensureIndex("body"); err != nil || got != ix {
		t.Fatalf("warm ensureIndex: got=%v err=%v", got, err)
	}
	if allocs := alloctest.PerRun(1000, func() {
		got, err := build.ensureIndex("body")
		if err != nil || got != ix {
			t.Fatalf("ensureIndex: got=%v err=%v", got, err)
		}
	}); allocs != 0 {
		t.Fatalf("ensureIndex allocs/run = %v, want 0", allocs)
	}

	var pin tinSnapshotPin
	pin.init(build)
	s, ok := pin.enterStripe()
	if !ok {
		t.Fatal("warm enterStripe failed")
	}
	pin.releaseStripe(s)
	if allocs := alloctest.PerRun(1000, func() {
		stripe, entered := pin.enterStripe()
		if !entered {
			t.Fatal("enterStripe failed")
		}
		pin.releaseStripe(stripe)
	}); allocs != 0 {
		t.Fatalf("enterStripe+releaseStripe allocs/run = %v, want 0", allocs)
	}
	pin.release()
}

func TestTinSnapshotPin16GoroutineStress(t *testing.T) {
	build := sealTinBuild(&tinSnapshotBuild{}, nil)
	var pin tinSnapshotPin
	pin.init(build)

	var (
		wg       sync.WaitGroup
		start    = make(chan struct{})
		inFlight atomic.Int64
		entered  atomic.Int64
		refused  atomic.Int64
	)
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 5000 {
				stripe, ok := pin.enterStripe()
				if !ok {
					refused.Add(1)
					continue
				}
				inFlight.Add(1)
				if !pin.live() {
					t.Error("pin reported not live while stripe held")
				}
				entered.Add(1)
				inFlight.Add(-1)
				pin.releaseStripe(stripe)
			}
		}()
	}
	close(start)
	pin.release()
	wg.Wait()
	if inFlight.Load() != 0 {
		t.Fatalf("inFlight = %d, want 0", inFlight.Load())
	}
	if pin.live() {
		t.Fatal("pin still live after close and all readers exited")
	}
	if got := build.refs.n.Load(); got != 0 {
		t.Fatalf("build refs = %d, want 0 (released exactly once)", got)
	}
}

func BenchmarkTinEnsureIndexParallel(b *testing.B) {
	ix := tin.NewIndex()
	paths := []tinDefSpec{{name: "body"}}
	build := &tinSnapshotBuild{
		paths:      paths,
		pathIndex:  buildTinPathIndex(paths),
		pathSlots:  []tinPathSlot{{index: ix}},
		indexCount: 1,
	}
	// Warm RCU publication once.
	if _, err := build.ensureIndex("body"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			got, err := build.ensureIndex("body")
			if err != nil || got != ix {
				b.Fatalf("ensureIndex: got=%v err=%v", got, err)
			}
		}
	})
}

func BenchmarkTinSnapshotPinEnterReleaseParallel(b *testing.B) {
	build := sealTinBuild(&tinSnapshotBuild{}, nil)
	var pin tinSnapshotPin
	pin.init(build)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			stripe, ok := pin.enterStripe()
			if !ok {
				b.Fatal("enterStripe failed")
			}
			pin.releaseStripe(stripe)
		}
	})
}
