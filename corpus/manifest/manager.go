package manifest

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// OpenOption configures Manager.Open behavior.
type OpenOption func(*openConfig)

type openConfig struct {
	clock              func() time.Time
	maxManifestBytes   int64
	stagingGracePeriod time.Duration
}

func resolveOpenConfig(opts []OpenOption) openConfig {
	cfg := openConfig{
		clock:              time.Now,
		maxManifestBytes:   DefaultMaxManifestBytes,
		stagingGracePeriod: DefaultStagingGracePeriod,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// WithStagingGracePeriod sets how long a staged candidate manifest keeps its
// referenced artifacts rooted against garbage collection (must be > 0, default
// DefaultStagingGracePeriod).
func WithStagingGracePeriod(d time.Duration) OpenOption {
	return func(c *openConfig) { c.stagingGracePeriod = d }
}

// WithClock overrides the clock used to populate PublishedAtUnix when Publish
// receives a manifest with PublishedAtUnix == 0.
func WithClock(fn func() time.Time) OpenOption {
	return func(c *openConfig) { c.clock = fn }
}

// WithMaxManifestBytes sets the upper bound in bytes for reading a single
// MANIFEST-<gen>.json file during Open and Verify (1..MaxAllowedManifestBytes,
// default DefaultMaxManifestBytes).
func WithMaxManifestBytes(limit int64) OpenOption {
	return func(c *openConfig) { c.maxManifestBytes = limit }
}

// Stats reports point-in-time operational and recovery counters for a Manager.
type Stats struct {
	CurrentGen                    uint64
	GenHWM                        uint64
	LiveGenerations               int
	TotalActivePins               int64
	RecoveredTempFiles            int
	RecoveredUncommittedManifests int
	Poisoned                      bool
	Closed                        bool
}

type testHooks struct {
	beforeManifestRename func(gen uint64, tmpName string) error
	afterManifestCommit  func(gen uint64) error
	beforeCurrentRename  func(gen uint64, tmpName string) error
	beforeManifestRemove func(gen uint64) error
	beforeHWMAdvance     func(gen uint64) error
	onDirSync            func(label string) error
}

// Manager coordinates crash-safe atomic generation publication, lock-free
// reader generation pinning, and reference-set-safe garbage collection inside
// a single manifest directory.
//
// An open Manager acquires an exclusive OS and in-process directory lock on
// .manifest.lock, ensuring single-publisher ownership across goroutines and
// processes. Close refuses to release the lock while active reader pins exist
// (returning ErrPinsActive) so no reopened Manager can reclaim artifacts under
// active readers.
type Manager struct {
	totalPins atomic.Int64
	latestGen atomic.Uint64
	genHWM    atomic.Uint64
	closed    atomic.Bool
	poison    atomic.Pointer[error]

	dir                  string
	root                 *os.Root
	dirFile              *os.File
	lockFile             *os.File
	clock                func() time.Time
	maxManifestBytes     int64
	stagingGracePeriod   time.Duration
	recoveredTemps       int
	recoveredUncommitted int

	// Lock hierarchy:
	//   - pubMu serializes Publish, CollectGarbage, and Close.
	//   - mu guards in-memory generation map/currentGen/pendingGCPaths; NEVER
	//     acquired across disk I/O so Verify never stalls Pin/PinLatest readers.
	//   - ioMu guards root/dirFile liveness against Close; Verify and
	//     OpenArtifact take ioMu.RLock() while Close takes ioMu.Lock() after
	//     releasing mu. Never acquire mu while owning ioMu.
	pubMu          sync.Mutex
	mu             sync.RWMutex
	ioMu           sync.RWMutex
	currentGen     uint64
	gens           corpusio.U64Table[*genSlot]
	pendingGCPaths bytemap.Set

	hooks *testHooks
}

// Open opens or initializes a generation manifest directory, acquires the
// exclusive directory lock, cleans orphaned .tmp-* files and uncommitted
// next-generation crash residue (including gen 1 on a fresh directory), and
// verifies CURRENT along with every live manifest's canonical SHA-256 and
// pinned artifact sizes and digests. Open fails with ErrGenerationRegressed
// when CURRENT is behind GEN_HWM, and never touches staging/ or pins/.
//
// Open fails closed on any missing, corrupt, tampered, or symlinked manifest
// or referenced artifact.
func Open(dir string, opts ...OpenOption) (*Manager, error) {
	if dir == "" {
		return nil, fmt.Errorf("%w: empty directory path", ErrInvalidConfig)
	}
	cfg := resolveOpenConfig(opts)
	if cfg.clock == nil {
		return nil, fmt.Errorf("%w: nil clock function", ErrInvalidConfig)
	}
	if cfg.maxManifestBytes <= 0 || cfg.maxManifestBytes > MaxAllowedManifestBytes {
		return nil, fmt.Errorf("%w: maxManifestBytes must be in [1, %d], got %d",
			ErrInvalidConfig, MaxAllowedManifestBytes, cfg.maxManifestBytes)
	}
	if cfg.stagingGracePeriod <= 0 {
		return nil, fmt.Errorf("%w: staging grace period must be > 0, got %s",
			ErrInvalidConfig, cfg.stagingGracePeriod)
	}

	cleanDir := filepath.Clean(dir)
	createdDir := false
	if preInfo, preErr := os.Lstat(cleanDir); preErr == nil {
		if preInfo.Mode()&os.ModeSymlink != 0 || !preInfo.IsDir() {
			return nil, fmt.Errorf("%w: %q is not a real directory", ErrUnsafePath, cleanDir)
		}
	} else if errors.Is(preErr, os.ErrNotExist) {
		createdDir = true
	} else {
		return nil, fmt.Errorf("manifest: lstat directory %q: %w", cleanDir, preErr)
	}

	if err := os.MkdirAll(cleanDir, 0o750); err != nil {
		return nil, fmt.Errorf("manifest: create directory %q: %w", cleanDir, err)
	}
	lstatInfo, err := os.Lstat(cleanDir)
	if err != nil {
		return nil, fmt.Errorf("manifest: lstat directory %q: %w", cleanDir, err)
	}
	if lstatInfo.Mode()&os.ModeSymlink != 0 || !lstatInfo.IsDir() {
		return nil, fmt.Errorf("%w: %q is not a real directory", ErrUnsafePath, cleanDir)
	}
	if createdDir {
		if err := syncPathDir(filepath.Dir(cleanDir)); err != nil {
			return nil, err
		}
	}

	root, err := os.OpenRoot(cleanDir)
	if err != nil {
		return nil, fmt.Errorf("manifest: open root %q: %w", cleanDir, err)
	}
	dirFile, err := root.Open(".")
	if err != nil {
		_ = root.Close()
		return nil, fmt.Errorf("manifest: open directory descriptor %q: %w", cleanDir, err)
	}
	openedInfo, err := dirFile.Stat()
	if err != nil || !openedInfo.IsDir() || !os.SameFile(lstatInfo, openedInfo) {
		_ = dirFile.Close()
		_ = root.Close()
		return nil, fmt.Errorf("%w: directory %q changed during open", ErrUnsafePath, cleanDir)
	}

	lockFile, err := openRegularLockFile(root, dirFile, LockFilename)
	if err != nil {
		_ = dirFile.Close()
		_ = root.Close()
		return nil, err
	}
	if err := storeio.LockWriter(lockFile); err != nil {
		_ = lockFile.Close()
		_ = dirFile.Close()
		_ = root.Close()
		if errors.Is(err, storeio.ErrWriterLocked) {
			return nil, fmt.Errorf("%w: %w", ErrDirectoryLocked, err)
		}
		return nil, fmt.Errorf("manifest: lock directory %q: %w", cleanDir, err)
	}

	m := &Manager{
		dir:                cleanDir,
		root:               root,
		dirFile:            dirFile,
		lockFile:           lockFile,
		clock:              cfg.clock,
		maxManifestBytes:   cfg.maxManifestBytes,
		stagingGracePeriod: cfg.stagingGracePeriod,
	}
	if err := m.recover(); err != nil {
		_ = m.Close()
		return nil, err
	}
	return m, nil
}

func (m *Manager) recover() error {
	cleanedTemps, err := cleanOrphanTempFiles(m.root, m.dirFile, nil)
	if err != nil {
		return err
	}
	m.recoveredTemps = cleanedTemps

	var (
		hasCurrent bool
		currentGen uint64
	)
	rawCurrent, err := readBoundedRegularFile(m.root, m.dirFile, CurrentFilename, maxCurrentFileBytes)
	if err != nil {
		if !errors.Is(err, ErrMissingArtifact) {
			return err
		}
	} else {
		gen, parseErr := parseCurrentPointer(rawCurrent)
		if parseErr != nil {
			return parseErr
		}
		hasCurrent = true
		currentGen = gen
	}

	// Generation numbers are never reused: fail closed when CURRENT is behind
	// the high-water mark instead of treating newer manifests as crash residue.
	hwm, hwmPresent, err := readGenHWM(m.root, m.dirFile)
	if err != nil {
		return err
	}
	if err := checkNotRegressed(hasCurrent, currentGen, hwmPresent, hwm); err != nil {
		return err
	}

	// Pass 1: Discover all manifest files before mutating anything.
	entries, err := fs.ReadDir(m.root.FS(), ".")
	if err != nil {
		return fmt.Errorf("manifest: list directory: %w", err)
	}
	var foundGens []uint64
	for _, entry := range entries {
		name := entry.Name()
		if len(name) < len(ManifestPrefix)+len(".JSON") ||
			!eqFoldASCII(name[:len(ManifestPrefix)], ManifestPrefix) ||
			!eqFoldASCII(name[len(name)-len(".JSON"):], ".JSON") {
			continue
		}
		gen, ok := ParseManifestFilename(name)
		if !ok {
			return fmt.Errorf("%w: malformed manifest filename %q", ErrCorruptManifest, name)
		}
		foundGens = append(foundGens, gen)
	}
	slices.Sort(foundGens)

	// Pass 2: Decide committed vs uncommitted crash residue.
	if !hasCurrent {
		if len(foundGens) == 0 {
			return nil
		}
		// A crash during the first Publish(1) between MANIFEST-1.json rename
		// and CURRENT rename leaves only MANIFEST-1.json with no CURRENT.
		if len(foundGens) == 1 && foundGens[0] == 1 {
			if err := m.removeUncommittedManifest(1); err != nil {
				return err
			}
			m.recoveredUncommitted = 1
			return nil
		}
		return fmt.Errorf("%w: missing %s pointer while manifests %v exist",
			ErrCorruptManifest, CurrentFilename, foundGens)
	}

	var (
		committedGens []uint64
		hasNext       bool
	)
	for _, gen := range foundGens {
		switch {
		case gen <= currentGen:
			committedGens = append(committedGens, gen)
		case currentGen < math.MaxUint64 && gen == currentGen+1:
			hasNext = true
		default:
			return fmt.Errorf("%w: unexpected future manifest %s ahead of %s=%d",
				ErrCorruptManifest, ManifestFilename(gen), CurrentFilename, currentGen)
		}
	}

	if !slices.Contains(committedGens, currentGen) {
		return fmt.Errorf("%w: %s points to missing %s",
			ErrCorruptManifest, CurrentFilename, ManifestFilename(currentGen))
	}

	if hasNext {
		if err := m.removeUncommittedManifest(currentGen + 1); err != nil {
			return err
		}
		m.recoveredUncommitted = 1
	}

	var verified verifiedArtifactCache
	var liveByPath bytemap.Table[uint32]
	var liveKeys []verifiedArtifactKey
	for _, gen := range committedGens {
		parsed, pathInfos, err := m.loadAndVerifyManifest(gen, &verified, true)
		if err != nil {
			return err
		}
		for _, ref := range parsed.allFileRefs() {
			k := verifiedArtifactKey{path: ref.path, sizeBytes: ref.sizeBytes, sha256: ref.sha256}
			if prevIdx, exists := liveByPath.GetString(ref.path); exists {
				if liveKeys[prevIdx] != k {
					return fmt.Errorf("%w: conflicting artifact metadata for %q across generations",
						ErrImmutableArtifactConflict, ref.path)
				}
			} else {
				liveByPath.PutString(ref.path, uint32(len(liveKeys)))
				liveKeys = append(liveKeys, k)
			}
		}
		m.gens.Put(gen, newGenSlot(parsed, pathInfos))
	}

	// CURRENT is advanced before GEN_HWM, so a crash between the two leaves the
	// mark one generation behind (or absent after the first publication).
	if !hwmPresent || hwm < currentGen {
		if err := writeGenHWM(m.root, m.dirFile, currentGen); err != nil {
			return err
		}
	}

	m.currentGen = currentGen
	m.latestGen.Store(currentGen)
	m.genHWM.Store(currentGen)
	return nil
}

func (m *Manager) removeUncommittedManifest(gen uint64) error {
	name := ManifestFilename(gen)
	info, lerr := m.root.Lstat(name)
	if lerr != nil {
		return fmt.Errorf("manifest: lstat uncommitted %q: %w", name, lerr)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return fmt.Errorf("%w: uncommitted manifest %q is not a regular file", ErrUnsafePath, name)
	}
	if err := m.root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("manifest: remove uncommitted %q: %w", name, err)
	}
	if err := syncDirFile(m.dirFile, "recover-uncommitted", nil); err != nil {
		return fmt.Errorf("manifest: fsync directory after uncommitted manifest cleanup: %w", err)
	}
	return nil
}

func (m *Manager) loadAndVerifyManifest(
	gen uint64,
	verified *verifiedArtifactCache,
	wantInfos bool,
) (*GenerationManifest, *pathInfoSet, error) {
	name := ManifestFilename(gen)
	raw, err := readBoundedRegularFile(m.root, m.dirFile, name, m.maxManifestBytes)
	if err != nil {
		if errors.Is(err, ErrMissingArtifact) {
			return nil, nil, fmt.Errorf("%w: %s missing", ErrCorruptManifest, name)
		}
		return nil, nil, err
	}
	parsed, err := ParseManifestJSON(raw)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", name, err)
	}
	if parsed.Gen != gen {
		return nil, nil, fmt.Errorf("%w: %s declares gen %d (want %d)", ErrCorruptManifest, name, parsed.Gen, gen)
	}
	refs := parsed.allFileRefs()
	var pathInfos *pathInfoSet
	if wantInfos {
		pathInfos = &pathInfoSet{}
		pathInfos.reserve(len(refs))
	}
	for _, ref := range refs {
		if cached, ok := verified.lookup(ref); ok {
			pathInfos.set(ref.path, cached)
			continue
		}
		info, err := verifyFileRefInRoot(m.root, m.dirFile, ref, false)
		if err != nil {
			return nil, nil, fmt.Errorf("%s: %w", name, err)
		}
		pathInfos.set(ref.path, info)
		verified.store(ref, info)
	}
	return parsed, pathInfos, nil
}

func (m *Manager) setPoison(err error) {
	if err == nil {
		return
	}
	e := err
	m.poison.CompareAndSwap(nil, &e)
}

func (m *Manager) checkPoisoned() error {
	if p := m.poison.Load(); p != nil {
		return fmt.Errorf("%w: %w", ErrManagerPoisoned, *p)
	}
	return nil
}

// Poisoned returns the underlying durability error if m has been poisoned by a
// post-rename fsync failure, or nil if m is healthy.
func (m *Manager) Poisoned() error {
	if m == nil {
		return nil
	}
	return m.checkPoisoned()
}

// Dir returns the clean directory path managed by m.
func (m *Manager) Dir() string {
	if m == nil {
		return ""
	}
	return m.dir
}

// CurrentGen returns the currently published generation number, or 0 if no
// generation has been published yet or m is nil/closed.
func (m *Manager) CurrentGen() uint64 {
	if m == nil || m.closed.Load() {
		return 0
	}
	return m.latestGen.Load()
}

// Close releases the exclusive directory lock and closes underlying directory
// handles. Close returns ErrPinsActive (leaving m open and locked) if any
// PinnedGeneration handles remain unreleased. Once all pins are released,
// Close succeeds and subsequent Close calls are idempotent no-ops.
func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	m.pubMu.Lock()
	defer m.pubMu.Unlock()

	m.mu.Lock()
	if m.closed.Load() {
		m.mu.Unlock()
		return nil
	}
	if active := m.totalPins.Load(); active > 0 {
		m.mu.Unlock()
		return fmt.Errorf("%w: %d active pins", ErrPinsActive, active)
	}
	m.closed.Store(true)
	m.mu.Unlock()

	m.ioMu.Lock()
	dirFile, lockFile, root := m.dirFile, m.lockFile, m.root
	m.dirFile, m.lockFile, m.root = nil, nil, nil
	m.ioMu.Unlock()

	var errs []error
	if dirFile != nil {
		if err := dirFile.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if lockFile != nil {
		if err := storeio.UnlockWriter(lockFile); err != nil {
			errs = append(errs, err)
		}
		if err := lockFile.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if root != nil {
		if err := root.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Latest returns a deep copy of the currently published GenerationManifest
// without acquiring a reader pin.
func (m *Manager) Latest() (*GenerationManifest, error) {
	if m == nil || m.closed.Load() {
		return nil, ErrClosed
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed.Load() {
		return nil, ErrClosed
	}
	if m.currentGen == 0 {
		return nil, ErrNoGeneration
	}
	slot, _ := m.gens.Get(m.currentGen)
	if slot == nil {
		return nil, ErrNoGeneration
	}
	return slot.manifest.Clone(), nil
}

// Manifest returns a deep copy of generation gen's GenerationManifest without
// acquiring a reader pin.
func (m *Manager) Manifest(gen uint64) (*GenerationManifest, error) {
	if m == nil || m.closed.Load() {
		return nil, ErrClosed
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed.Load() {
		return nil, ErrClosed
	}
	slot, _ := m.gens.Get(gen)
	if slot == nil {
		return nil, fmt.Errorf("%w: generation %d", ErrGenerationNotFound, gen)
	}
	return slot.manifest.Clone(), nil
}

// ListGenerations returns the ascending sorted generation numbers currently
// retained by m.
func (m *Manager) ListGenerations() ([]uint64, error) {
	if m == nil || m.closed.Load() {
		return nil, ErrClosed
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed.Load() {
		return nil, ErrClosed
	}
	out := make([]uint64, 0, m.gens.Len())
	m.gens.Range(func(gen uint64, _ *genSlot) bool {
		out = append(out, gen)
		return true
	})
	slices.Sort(out)
	return out, nil
}

// ActivePins returns the current active reader reference count for gen.
func (m *Manager) ActivePins(gen uint64) int64 {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	slot, _ := m.gens.Get(gen)
	m.mu.RUnlock()
	if slot == nil {
		return 0
	}
	return slot.activePins()
}

// Stats returns a point-in-time snapshot of Manager state and recovery metrics.
func (m *Manager) Stats() Stats {
	if m == nil {
		return Stats{Closed: true}
	}
	m.mu.RLock()
	st := Stats{
		CurrentGen:                    m.currentGen,
		GenHWM:                        m.genHWM.Load(),
		LiveGenerations:               m.gens.Len(),
		TotalActivePins:               m.totalPins.Load(),
		RecoveredTempFiles:            m.recoveredTemps,
		RecoveredUncommittedManifests: m.recoveredUncommitted,
		Poisoned:                      m.poison.Load() != nil,
		Closed:                        m.closed.Load(),
	}
	m.mu.RUnlock()
	return st
}

// Verify pins generation gen internally, releases m.mu, and re-reads
// MANIFEST-<gen>.json along with every referenced artifact from disk to verify
// its canonical ManifestSHA256, exact SizeBytes, and SHA-256 digest without
// following symlinks or stalling concurrent Pin/PinLatest readers.
func (m *Manager) Verify(gen uint64) error {
	if m == nil || m.closed.Load() {
		return ErrClosed
	}
	pin, err := m.Pin(gen)
	if err != nil {
		return err
	}
	defer pin.Release()

	m.ioMu.RLock()
	defer m.ioMu.RUnlock()
	if m.closed.Load() {
		return ErrClosed
	}
	_, _, err = m.loadAndVerifyManifest(gen, nil, false)
	return err
}
