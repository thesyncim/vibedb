package clusterversion

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

func packVersion(v Version) uint32 {
	return uint32(v.Major)<<16 | uint32(v.Minor)
}

func unpackVersion(packed uint32) Version {
	return Version{
		Major: uint16(packed >> 16),
		Minor: uint16(packed & 0xffff),
	}
}

// FeatureGate is a thread-safe, monotonic runtime gate mapping protocol and
// storage capabilities to their minimum required cluster ActiveVersion.
//
// During a mixed-version N / N+1 rolling upgrade, ActiveVersion remains pinned
// at N so newly upgraded N+1 binaries continue emitting N-compatible wire frames
// and on-disk records. Once every live node supports N+1 and Finalize commits
// the new ActiveVersion via CAS, calling Advance atomically activates all N+1
// capabilities without a restart.
type FeatureGate struct {
	active atomic.Uint32

	mu     sync.RWMutex
	custom map[string]Version
}

// NewFeatureGate constructs a FeatureGate initialized at initialActive.
func NewFeatureGate(initialActive Version) (*FeatureGate, error) {
	if !initialActive.Valid() {
		return nil, fmt.Errorf("%w: zero initial active version", ErrInvalidVersion)
	}
	fg := &FeatureGate{
		custom: make(map[string]Version, len(builtinFeatureSpecs)),
	}
	fg.active.Store(packVersion(initialActive))
	for _, spec := range builtinFeatureSpecs {
		fg.custom[spec.name] = FeatureMinVersion(spec.feature)
	}
	return fg, nil
}

// ActiveVersion returns the current cluster active version observed by this gate.
func (g *FeatureGate) ActiveVersion() Version {
	if g == nil {
		return Version{}
	}
	return unpackVersion(g.active.Load())
}

// Advance monotonically advances the gate's ActiveVersion to next.
// Calling Advance with the current version is a no-op; attempting to move
// backwards fails closed with ErrVersionDowngrade.
func (g *FeatureGate) Advance(next Version) error {
	if g == nil || !next.Valid() {
		return ErrInvalidVersion
	}
	targetPacked := packVersion(next)
	for {
		curPacked := g.active.Load()
		cur := unpackVersion(curPacked)
		cmp := next.Compare(cur)
		if cmp < 0 {
			return fmt.Errorf("%w: active gate %s -> %s", ErrVersionDowngrade, cur, next)
		}
		if cmp == 0 {
			return nil
		}
		if g.active.CompareAndSwap(curPacked, targetPacked) {
			return nil
		}
	}
}

// Enabled reports whether built-in feature f is enabled at the current active
// cluster version. This is lock-free and safe for hot serving paths.
func (g *FeatureGate) Enabled(f Feature) bool {
	if g == nil {
		return false
	}
	return f.Enabled(g.ActiveVersion())
}

// Register registers a named protocol or storage capability gated on
// minVersion. Re-registering an existing name with a different version is
// rejected to keep activation thresholds immutable at runtime.
func (g *FeatureGate) Register(name string, minVersion Version) error {
	if g == nil {
		return ErrInvalidVersion
	}
	name = strings.TrimSpace(name)
	if name == "" || !minVersion.Valid() {
		return fmt.Errorf("%w: invalid capability registration %q -> %s", ErrInvalidVersion, name, minVersion)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if existing, ok := g.custom[name]; ok {
		if existing != minVersion {
			return fmt.Errorf("%w: capability %q already registered at %s (got %s)", ErrInvalidVersion, name, existing, minVersion)
		}
		return nil
	}
	g.custom[name] = minVersion
	return nil
}

// EnabledByName reports whether the named capability is registered and enabled
// at the current ActiveVersion. Unknown capabilities fail closed (false).
func (g *FeatureGate) EnabledByName(name string) bool {
	if g == nil {
		return false
	}
	active := g.ActiveVersion()
	if !active.Valid() {
		return false
	}
	g.mu.RLock()
	minV, ok := g.custom[name]
	g.mu.RUnlock()
	if !ok || !minV.Valid() {
		return false
	}
	return active.Compare(minV) >= 0
}

// MinVersionByName returns the minimum ActiveVersion required for a named
// capability, if registered.
func (g *FeatureGate) MinVersionByName(name string) (Version, bool) {
	if g == nil {
		return Version{}, false
	}
	g.mu.RLock()
	minV, ok := g.custom[name]
	g.mu.RUnlock()
	return minV, ok
}

// EnabledFeatures returns the sorted list of all registered capability names
// currently enabled at the gate's ActiveVersion.
func (g *FeatureGate) EnabledFeatures() []string {
	if g == nil {
		return nil
	}
	active := g.ActiveVersion()
	if !active.Valid() {
		return nil
	}
	g.mu.RLock()
	out := make([]string, 0, len(g.custom))
	for name, minV := range g.custom {
		if minV.Valid() && active.Compare(minV) >= 0 {
			out = append(out, name)
		}
	}
	g.mu.RUnlock()
	sort.Strings(out)
	return out
}
