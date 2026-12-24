package clusterversion

import (
	"fmt"
	"strings"
	"sync"
	"testing"
)

func TestFeatureGateRCUZeroAllocsAndStress(t *testing.T) {
	fg, err := NewFeatureGate(V1_1)
	if err != nil {
		t.Fatal(err)
	}
	if got := testing.AllocsPerRun(200, func() {
		if !fg.EnabledByName("rolling_upgrade_v1") {
			t.Fatal("expected enabled")
		}
		if v, ok := fg.MinVersionByName("base_rf3"); !ok || v != V1_0 {
			t.Fatalf("unexpected min version: %v %v", v, ok)
		}
		if !fg.Enabled(FeatureBatchedCopy) {
			t.Fatal("expected feature enabled")
		}
		if v, err := ParseVersion("12.345"); err != nil || v != (Version{Major: 12, Minor: 345}) {
			t.Fatalf("ParseVersion: %v %v", v, err)
		}
	}); got != 0 {
		t.Fatalf("warm allocs (<=16 linear path) = %v, want 0", got)
	}

	// Cross featureGateLinearLimit to exercise the immutable map snapshot path.
	for i := range 24 {
		name := fmt.Sprintf("ext_cap_%02d", i)
		if err := fg.Register(name, V1_1); err != nil {
			t.Fatal(err)
		}
	}
	if !fg.EnabledByName("ext_cap_23") || fg.EnabledByName("does_not_exist") {
		t.Fatal("map snapshot lookup mismatch")
	}
	if got := testing.AllocsPerRun(200, func() {
		if !fg.EnabledByName("ext_cap_23") {
			t.Fatal("expected ext_cap_23 enabled")
		}
	}); got != 0 {
		t.Fatalf("warm allocs (>16 map path) = %v, want 0", got)
	}

	// Invalid ParseVersion inputs must fail closed.
	for _, bad := range []string{"", ".", "1.", ".1", "1.2.3", "0.0", "x.1", "1.y", "99999.1"} {
		if _, err := ParseVersion(bad); err == nil {
			t.Fatalf("expected ParseVersion(%q) error", bad)
		}
	}

	// 16-goroutine concurrent Register + EnabledByName + MinVersionByName + Advance stress.
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 500 {
				if id == 0 && i < 32 {
					_ = fg.Register(fmt.Sprintf("dyn_%02d", i), V1_1)
				}
				if id == 1 && i == 100 {
					_ = fg.Advance(Version{Major: 1, Minor: 2})
				}
				_ = fg.EnabledByName("base_rf3")
				_ = fg.EnabledByName("ext_cap_12")
				_, _ = fg.MinVersionByName("rolling_upgrade_v1")
			}
		}(g)
	}
	wg.Wait()
	if !fg.EnabledByName("dyn_31") {
		t.Fatal("expected dyn_31 registered after stress")
	}
}

type legacyRWMutexGate struct {
	mu     sync.RWMutex
	active Version
	custom map[string]Version
}

func (g *legacyRWMutexGate) enabledByName(name string) bool {
	g.mu.RLock()
	minV, ok := g.custom[name]
	active := g.active
	g.mu.RUnlock()
	return ok && active.Compare(minV) >= 0
}

func BenchmarkFeatureGateEnabledByNameParallel(b *testing.B) {
	fg, err := NewFeatureGate(V1_1)
	if err != nil {
		b.Fatal(err)
	}
	leg := &legacyRWMutexGate{
		active: V1_1,
		custom: make(map[string]Version, len(builtinFeatureSpecs)),
	}
	for _, spec := range builtinFeatureSpecs {
		leg.custom[spec.name] = FeatureMinVersion(spec.feature)
	}
	b.Run("LegacyRWMutex", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if !leg.enabledByName("rolling_upgrade_v1") {
					b.Fatal("unexpected false")
				}
			}
		})
	})
	b.Run("WaitFreeRCU", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if !fg.EnabledByName("rolling_upgrade_v1") {
					b.Fatal("unexpected false")
				}
			}
		})
	})
}

func BenchmarkParseVersion(b *testing.B) {
	b.Run("SplitLegacy", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			parts := strings.Split("12.345", ".")
			if len(parts) != 2 {
				b.Fatal("bad")
			}
		}
	})
	b.Run("ZeroAlloc", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ParseVersion("12.345"); err != nil {
				b.Fatal(err)
			}
		}
	})
}
