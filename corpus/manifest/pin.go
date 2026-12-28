package manifest

import (
	"fmt"
	"math"
	"os"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

const (
	reapedRefState int64 = math.MinInt64
	maxActivePins  int64 = (int64(1) << 62) - 1
)

type pathInfoSet struct {
	idx   bytemap.Table[uint32]
	infos []os.FileInfo
}

func (p *pathInfoSet) reserve(n int) {
	if p == nil || n <= 0 {
		return
	}
	p.idx.Reserve(n)
	if cap(p.infos) < n {
		p.infos = make([]os.FileInfo, len(p.infos), n)
	}
}

func (p *pathInfoSet) set(relPath string, fi os.FileInfo) {
	if p == nil {
		return
	}
	if i, ok := p.idx.GetString(relPath); ok {
		p.infos[i] = fi
		return
	}
	p.idx.PutString(relPath, uint32(len(p.infos)))
	p.infos = append(p.infos, fi)
}

func (p *pathInfoSet) get(relPath string) (os.FileInfo, bool) {
	if p == nil {
		return nil, false
	}
	i, ok := p.idx.GetString(relPath)
	if !ok {
		return nil, false
	}
	return p.infos[i], true
}

type genSlot struct {
	refs      atomic.Int64 // >= 0 active pins; reapedRefState once reclaimed by GC
	manifest  *GenerationManifest
	paths     []string
	pathSet   bytemap.Table[uint32] // relPath -> index into pathInfos
	pathInfos []os.FileInfo         // parallel to paths
}

func (s *genSlot) pathInfo(relPath string) (os.FileInfo, bool) {
	if s == nil {
		return nil, false
	}
	i, ok := s.pathSet.GetString(relPath)
	if !ok || int(i) >= len(s.pathInfos) {
		return nil, false
	}
	return s.pathInfos[i], true
}

func newGenSlot(m *GenerationManifest, infos *pathInfoSet) *genSlot {
	cp := m.Clone()
	refs := cp.allFileRefs()
	paths := make([]string, 0, len(refs))
	pathInfos := make([]os.FileInfo, 0, len(refs))
	var pathSet bytemap.Table[uint32]
	if len(refs) > 0 {
		pathSet.Reserve(len(refs))
	}
	for _, r := range refs {
		if pathSet.HasString(r.path) {
			continue
		}
		pathSet.PutString(r.path, uint32(len(paths)))
		paths = append(paths, r.path)
		var fi os.FileInfo
		if infos != nil {
			fi, _ = infos.get(r.path)
		}
		pathInfos = append(pathInfos, fi)
	}
	return &genSlot{
		manifest:  cp,
		paths:     paths,
		pathSet:   pathSet,
		pathInfos: pathInfos,
	}
}

// newGenSlotFrom clones a reaped slot back into a fresh live slot (refs == 0)
// without rebuilding its path index from a map.
func newGenSlotFrom(src *genSlot) *genSlot {
	var pathSet bytemap.Table[uint32]
	if len(src.paths) > 0 {
		pathSet.Reserve(len(src.paths))
		for i, p := range src.paths {
			pathSet.PutString(p, uint32(i))
		}
	}
	infos := make([]os.FileInfo, len(src.pathInfos))
	copy(infos, src.pathInfos)
	paths := make([]string, len(src.paths))
	copy(paths, src.paths)
	return &genSlot{
		manifest:  src.manifest.Clone(),
		paths:     paths,
		pathSet:   pathSet,
		pathInfos: infos,
	}
}

type pinAttempt uint8

const (
	pinOK pinAttempt = iota
	pinReaped
	pinSaturated
)

func (s *genSlot) tryPin() pinAttempt {
	for {
		cur := s.refs.Load()
		if cur < 0 {
			return pinReaped
		}
		if cur >= maxActivePins {
			return pinSaturated
		}
		if s.refs.CompareAndSwap(cur, cur+1) {
			return pinOK
		}
	}
}

func (s *genSlot) tryReap() bool {
	return s.refs.CompareAndSwap(0, reapedRefState)
}

func (s *genSlot) activePins() int64 {
	if v := s.refs.Load(); v > 0 {
		return v
	}
	return 0
}

// PinLatest atomically pins the currently published generation so neither its
// manifest nor any of its referenced artifacts can be collected until Release
// is called on the returned handle.
func (m *Manager) PinLatest() (*PinnedGeneration, error) {
	if m == nil || m.closed.Load() {
		return nil, ErrClosed
	}
	m.mu.RLock()
	if m.closed.Load() {
		m.mu.RUnlock()
		return nil, ErrClosed
	}
	if m.currentGen == 0 {
		m.mu.RUnlock()
		return nil, ErrNoGeneration
	}
	slot, _ := m.gens.Get(m.currentGen)
	if slot == nil {
		m.mu.RUnlock()
		return nil, ErrNoGeneration
	}
	attempt := slot.tryPin()
	if attempt == pinOK {
		m.totalPins.Add(1)
	}
	m.mu.RUnlock()
	return m.finishPin(slot, attempt)
}

// Pin atomically pins a specific live generation gen so neither its manifest
// nor any of its referenced artifacts can be collected until Release is called
// on the returned handle.
func (m *Manager) Pin(gen uint64) (*PinnedGeneration, error) {
	if m == nil || m.closed.Load() {
		return nil, ErrClosed
	}
	if gen == 0 {
		return nil, fmt.Errorf("%w: generation 0", ErrGenerationNotFound)
	}
	m.mu.RLock()
	if m.closed.Load() {
		m.mu.RUnlock()
		return nil, ErrClosed
	}
	slot, _ := m.gens.Get(gen)
	if slot == nil {
		m.mu.RUnlock()
		return nil, fmt.Errorf("%w: generation %d", ErrGenerationNotFound, gen)
	}
	attempt := slot.tryPin()
	if attempt == pinOK {
		m.totalPins.Add(1)
	}
	m.mu.RUnlock()
	return m.finishPin(slot, attempt)
}

func (m *Manager) finishPin(slot *genSlot, attempt pinAttempt) (*PinnedGeneration, error) {
	switch attempt {
	case pinOK:
		return &PinnedGeneration{mgr: m, slot: slot}, nil
	case pinSaturated:
		return nil, ErrPinLimitExceeded
	default:
		return nil, fmt.Errorf("%w: generation %d", ErrGenerationNotFound, slot.manifest.Gen)
	}
}

// PinnedGeneration is an active reader lease pinning a specific immutable
// generation and all of its referenced artifacts against garbage collection.
// Call Release when finished; Release is idempotent and never underflows.
// Manager.Close refuses to release the directory lock while active pins remain.
type PinnedGeneration struct {
	mgr      *Manager
	slot     *genSlot
	released atomic.Bool
}

// Gen returns the pinned generation number, or 0 if p is nil.
func (p *PinnedGeneration) Gen() uint64 {
	if p == nil || p.slot == nil {
		return 0
	}
	return p.slot.manifest.Gen
}

// Released reports whether p has been released.
func (p *PinnedGeneration) Released() bool {
	if p == nil {
		return true
	}
	return p.released.Load()
}

// Manifest returns a deep copy of the pinned GenerationManifest, or nil if p
// is nil or already released.
func (p *PinnedGeneration) Manifest() *GenerationManifest {
	if p == nil || p.slot == nil || p.released.Load() {
		return nil
	}
	return p.slot.manifest.Clone()
}

// Sidecar returns the named sidecar pinned by this generation.
func (p *PinnedGeneration) Sidecar(name string) (SidecarRef, bool) {
	if p == nil || p.slot == nil || p.released.Load() {
		return SidecarRef{}, false
	}
	return p.slot.manifest.Sidecar(name)
}

// DeltasForSource returns a copy of all deltas in this generation matching
// sourceTag in their canonical monotonic sequence order.
func (p *PinnedGeneration) DeltasForSource(sourceTag string) []DeltaRef {
	if p == nil || p.slot == nil || p.released.Load() || sourceTag == "" {
		return nil
	}
	var out []DeltaRef
	for _, d := range p.slot.manifest.Deltas {
		if d.SourceTag == sourceTag {
			out = append(out, d)
		}
	}
	return out
}

// OpenArtifact opens a read-only descriptor for relPath using O_NOFOLLOW inside
// the manifest directory. Only artifact paths explicitly pinned by this
// generation may be opened; calling OpenArtifact after Release returns
// ErrPinReleased and calling it on a closed Manager returns ErrClosed.
func (p *PinnedGeneration) OpenArtifact(relPath string) (*os.File, error) {
	if p == nil || p.slot == nil || p.released.Load() {
		return nil, ErrPinReleased
	}
	if err := ValidateRelativePath(relPath); err != nil {
		return nil, err
	}
	if !p.slot.pathSet.HasString(relPath) {
		return nil, fmt.Errorf("%w: %q is not referenced by generation %d",
			ErrMissingArtifact, relPath, p.slot.manifest.Gen)
	}

	m := p.mgr
	m.ioMu.RLock()
	defer m.ioMu.RUnlock()
	if m.closed.Load() {
		return nil, ErrClosed
	}
	if p.released.Load() {
		return nil, ErrPinReleased
	}
	f, _, err := openRegularReadOnly(m.root, m.dirFile, relPath)
	return f, err
}

// Release drops this reader's reference count on the pinned generation.
// Release is safe for concurrent calls, strictly idempotent, and never
// underflows the generation's reference counter.
func (p *PinnedGeneration) Release() {
	if p == nil || p.slot == nil {
		return
	}
	if !p.released.CompareAndSwap(false, true) {
		return
	}
	for {
		cur := p.slot.refs.Load()
		if cur <= 0 {
			panic("manifest: generation pin reference count underflow")
		}
		if p.slot.refs.CompareAndSwap(cur, cur-1) {
			p.mgr.totalPins.Add(-1)
			return
		}
	}
}
