package clusterversion

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

const featureGateLinearLimit = 16

type featureGateEntry struct {
	name    string
	minPack uint32
}

type featureGateSnapshot struct {
	entries []featureGateEntry
	byName  *bytemap.Table[uint32] // populated when len(entries) > featureGateLinearLimit
}

func (s *featureGateSnapshot) lookup(name string) (uint32, bool) {
	if s == nil {
		return 0, false
	}
	if s.byName != nil {
		return s.byName.GetString(name)
	}
	for i := range s.entries {
		if s.entries[i].name == name {
			return s.entries[i].minPack, true
		}
	}
	return 0, false
}

func newFeatureGateSnapshot(entries []featureGateEntry) *featureGateSnapshot {
	snap := &featureGateSnapshot{entries: entries}
	if len(entries) > featureGateLinearLimit {
		tbl := bytemap.NewTable[uint32](len(entries))
		for _, e := range entries {
			tbl.PutString(e.name, e.minPack)
		}
		snap.byName = tbl
	}
	return snap
}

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
	snap   atomic.Pointer[featureGateSnapshot]

	mu sync.Mutex // serializes rare Register mutations (copy-on-write snapshot)
}

// NewFeatureGate constructs a FeatureGate initialized at initialActive.
func NewFeatureGate(initialActive Version) (*FeatureGate, error) {
	if !initialActive.Valid() {
		return nil, fmt.Errorf("%w: zero initial active version", ErrInvalidVersion)
	}
	entries := make([]featureGateEntry, len(builtinFeatureSpecs))
	for i, spec := range builtinFeatureSpecs {
		entries[i] = featureGateEntry{
			name:    spec.name,
			minPack: packVersion(FeatureMinVersion(spec.feature)),
		}
	}
	fg := &FeatureGate{}
	fg.active.Store(packVersion(initialActive))
	fg.snap.Store(newFeatureGateSnapshot(entries))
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
	targetPack := packVersion(minVersion)
	g.mu.Lock()
	defer g.mu.Unlock()
	cur := g.snap.Load()
	if existingPack, ok := cur.lookup(name); ok {
		if existingPack != targetPack {
			return fmt.Errorf("%w: capability %q already registered at %s (got %s)", ErrInvalidVersion, name, unpackVersion(existingPack), minVersion)
		}
		return nil
	}
	var prev []featureGateEntry
	if cur != nil {
		prev = cur.entries
	}
	nextEntries := make([]featureGateEntry, len(prev)+1)
	copy(nextEntries, prev)
	nextEntries[len(prev)] = featureGateEntry{name: name, minPack: targetPack}
	g.snap.Store(newFeatureGateSnapshot(nextEntries))
	return nil
}

// EnabledByName reports whether the named capability is registered and enabled
// at the current ActiveVersion. Unknown capabilities fail closed (false).
// Wait-free and allocation-free.
func (g *FeatureGate) EnabledByName(name string) bool {
	if g == nil {
		return false
	}
	activePack := g.active.Load()
	if activePack == 0 {
		return false
	}
	minPack, ok := g.snap.Load().lookup(name)
	if !ok || minPack == 0 {
		return false
	}
	return activePack >= minPack
}

// MinVersionByName returns the minimum ActiveVersion required for a named
// capability, if registered. Wait-free and allocation-free.
func (g *FeatureGate) MinVersionByName(name string) (Version, bool) {
	if g == nil {
		return Version{}, false
	}
	minPack, ok := g.snap.Load().lookup(name)
	if !ok {
		return Version{}, false
	}
	return unpackVersion(minPack), true
}

// EnabledFeatures returns the sorted list of all registered capability names
// currently enabled at the gate's ActiveVersion.
func (g *FeatureGate) EnabledFeatures() []string {
	if g == nil {
		return nil
	}
	activePack := g.active.Load()
	if activePack == 0 {
		return nil
	}
	snap := g.snap.Load()
	if snap == nil {
		return nil
	}
	out := make([]string, 0, len(snap.entries))
	for _, e := range snap.entries {
		if e.minPack != 0 && activePack >= e.minPack {
			out = append(out, e.name)
		}
	}
	slices.Sort(out)
	return out
}
