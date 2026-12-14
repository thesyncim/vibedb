package manifest

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// OpenOption configures Manager.Open behavior.
type OpenOption func(*openConfig)

type openConfig struct {
	clock            func() time.Time
	maxManifestBytes int64
}

func defaultOpenConfig() openConfig {
	return openConfig{
		clock:            time.Now,
		maxManifestBytes: DefaultMaxManifestBytes,
	}
}

// WithClock overrides the clock used to populate PublishedAtUnix when Publish
// receives a manifest with PublishedAtUnix == 0.
func WithClock(fn func() time.Time) OpenOption {
	return func(c *openConfig) { c.clock = fn }
}

// WithMaxManifestBytes sets the upper bound in bytes for reading a single
// MANIFEST-<gen>.json file during Open and Verify (default DefaultMaxManifestBytes).
func WithMaxManifestBytes(limit int64) OpenOption {
	return func(c *openConfig) { c.maxManifestBytes = limit }
}

// Stats reports point-in-time operational and recovery counters for a Manager.
type Stats struct {
	CurrentGen                    uint64
	LiveGenerations               int
	TotalActivePins               int64
	RecoveredTempFiles            int
	RecoveredUncommittedManifests int
	Closed                        bool
}

type verifiedArtifactKey struct {
	path      string
	sizeBytes int64
	sha256    string
}

type testHooks struct {
	beforeManifestRename func(gen uint64, tmpName string) error
	afterManifestCommit  func(gen uint64) error
	beforeCurrentRename  func(gen uint64, tmpName string) error
}

// Manager coordinates crash-safe atomic generation publication, lock-free
// reader generation pinning, and reference-set-safe garbage collection inside
// a single manifest directory.
//
// An open Manager acquires an exclusive OS and in-process directory lock on
// .manifest.lock, ensuring single-publisher ownership across goroutines and
// processes. Close releases the lock and closes all directory descriptors.
type Manager struct {
	totalPins atomic.Int64
	latestGen atomic.Uint64
	closed    atomic.Bool

	dir                  string
	root                 *os.Root
	dirFile              *os.File
	lockFile             *os.File
	clock                func() time.Time
	maxManifestBytes     int64
	recoveredTemps       int
	recoveredUncommitted int

	// Lock ordering: pubMu (outer) -> mu (inner). Never invert this order.
	pubMu      sync.Mutex
	mu         sync.RWMutex
	currentGen uint64
	gens       map[uint64]*genSlot

	hooks *testHooks
}

// Open opens or initializes a generation manifest directory, acquires the
// exclusive directory lock, cleans orphaned .tmp-* files and uncommitted
// next-generation crash residue, and verifies CURRENT along with every live
// manifest's canonical SHA-256 and pinned artifact sizes and digests.
//
// Open fails closed on any missing, corrupt, tampered, or symlinked manifest
// or referenced artifact.
func Open(dir string, opts ...OpenOption) (*Manager, error) {
	if dir == "" {
		return nil, fmt.Errorf("%w: empty directory path", ErrInvalidConfig)
	}
	cfg := defaultOpenConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.clock == nil {
		return nil, fmt.Errorf("%w: nil clock function", ErrInvalidConfig)
	}
	if cfg.maxManifestBytes <= 0 {
		return nil, fmt.Errorf("%w: maxManifestBytes must be > 0, got %d", ErrInvalidConfig, cfg.maxManifestBytes)
	}

	cleanDir := filepath.Clean(dir)
	if preInfo, preErr := os.Lstat(cleanDir); preErr == nil {
		if preInfo.Mode()&os.ModeSymlink != 0 || !preInfo.IsDir() {
			return nil, fmt.Errorf("%w: %q is not a real directory", ErrUnsafePath, cleanDir)
		}
	} else if !errors.Is(preErr, os.ErrNotExist) {
		return nil, fmt.Errorf("manifest: lstat directory %q: %w", cleanDir, preErr)
	}
	if err := os.MkdirAll(cleanDir, 0o750); err != nil {
		return nil, fmt.Errorf("manifest: create directory %q: %w", cleanDir, err)
	}
	info, err := os.Lstat(cleanDir)
	if err != nil {
		return nil, fmt.Errorf("manifest: lstat directory %q: %w", cleanDir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, fmt.Errorf("%w: %q is not a real directory", ErrUnsafePath, cleanDir)
	}

	root, err := os.OpenRoot(cleanDir)
	if err != nil {
		return nil, fmt.Errorf("manifest: open root %q: %w", cleanDir, err)
	}
	lockFile, err := openRegularLockFile(root, LockFilename)
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	if err := storeio.LockWriter(lockFile); err != nil {
		_ = lockFile.Close()
		_ = root.Close()
		if errors.Is(err, storeio.ErrWriterLocked) {
			return nil, fmt.Errorf("%w: %w", ErrDirectoryLocked, err)
		}
		return nil, fmt.Errorf("manifest: lock directory %q: %w", cleanDir, err)
	}

	dirFile, err := root.Open(".")
	if err != nil {
		_ = storeio.UnlockWriter(lockFile)
		_ = lockFile.Close()
		_ = root.Close()
		return nil, fmt.Errorf("manifest: open directory descriptor %q: %w", cleanDir, err)
	}

	m := &Manager{
		dir:              cleanDir,
		root:             root,
		dirFile:          dirFile,
		lockFile:         lockFile,
		clock:            cfg.clock,
		maxManifestBytes: cfg.maxManifestBytes,
		gens:             make(map[uint64]*genSlot),
	}
	if err := m.recover(); err != nil {
		_ = m.Close()
		return nil, err
	}
	return m, nil
}

func (m *Manager) recover() error {
	cleanedTemps, err := cleanOrphanTempFiles(m.root, m.dirFile)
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

	entries, err := fs.ReadDir(m.root.FS(), ".")
	if err != nil {
		return fmt.Errorf("manifest: list directory: %w", err)
	}

	var (
		committedGens      []uint64
		uncommittedCleaned int
	)
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(strings.ToUpper(name), ManifestPrefix) {
			continue
		}
		gen, ok := ParseManifestFilename(name)
		if !ok {
			return fmt.Errorf("%w: malformed manifest filename %q", ErrCorruptManifest, name)
		}
		if !hasCurrent {
			return fmt.Errorf("%w: missing %s pointer while %s exists", ErrCorruptManifest, CurrentFilename, name)
		}
		if currentGen < math.MaxUint64 && gen == currentGen+1 {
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
			uncommittedCleaned++
			continue
		}
		if gen > currentGen {
			return fmt.Errorf("%w: unexpected future manifest %s ahead of %s=%d",
				ErrCorruptManifest, name, CurrentFilename, currentGen)
		}
		committedGens = append(committedGens, gen)
	}

	if uncommittedCleaned > 0 {
		if err := syncDirFile(m.dirFile); err != nil {
			return fmt.Errorf("manifest: fsync directory after uncommitted manifest cleanup: %w", err)
		}
		m.recoveredUncommitted = uncommittedCleaned
	}

	if !hasCurrent {
		return nil
	}

	slices.Sort(committedGens)
	if !slices.Contains(committedGens, currentGen) {
		return fmt.Errorf("%w: %s points to missing %s",
			ErrCorruptManifest, CurrentFilename, ManifestFilename(currentGen))
	}

	verified := make(map[verifiedArtifactKey]struct{})
	for _, gen := range committedGens {
		parsed, err := m.loadAndVerifyManifestLocked(gen, verified)
		if err != nil {
			return err
		}
		m.gens[gen] = newGenSlot(parsed)
	}

	m.currentGen = currentGen
	m.latestGen.Store(currentGen)
	return nil
}

func (m *Manager) loadAndVerifyManifestLocked(gen uint64, verified map[verifiedArtifactKey]struct{}) (*GenerationManifest, error) {
	name := ManifestFilename(gen)
	raw, err := readBoundedRegularFile(m.root, m.dirFile, name, m.maxManifestBytes)
	if err != nil {
		if errors.Is(err, ErrMissingArtifact) {
			return nil, fmt.Errorf("%w: %s missing", ErrCorruptManifest, name)
		}
		return nil, err
	}
	parsed, err := ParseManifestJSON(raw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	if parsed.Gen != gen {
		return nil, fmt.Errorf("%w: %s declares gen %d (want %d)", ErrCorruptManifest, name, parsed.Gen, gen)
	}
	for _, ref := range parsed.allFileRefs() {
		key := verifiedArtifactKey{path: ref.path, sizeBytes: ref.sizeBytes, sha256: ref.sha256}
		if verified != nil {
			if _, ok := verified[key]; ok {
				continue
			}
		}
		if err := verifyFileRefInRoot(m.root, m.dirFile, ref); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if verified != nil {
			verified[key] = struct{}{}
		}
	}
	return parsed, nil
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
// handles. Close is idempotent. Previously acquired PinnedGeneration handles
// remain safe to Release after Close.
func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	m.pubMu.Lock()
	defer m.pubMu.Unlock()

	if m.closed.Swap(true) {
		return nil
	}

	m.mu.Lock()
	dirFile, lockFile, root := m.dirFile, m.lockFile, m.root
	m.dirFile, m.lockFile, m.root = nil, nil, nil
	m.mu.Unlock()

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

// Publish validates in, verifies every referenced relative artifact file on
// disk (via O_NOFOLLOW, exact SizeBytes, and exact SHA-256), writes
// MANIFEST-<gen>.json atomically, fsyncs the directory, and atomically
// updates CURRENT to point to <gen>.
//
// in.Gen must strictly equal CurrentGen()+1. If in.SchemaVersion is 0, it
// defaults to SchemaVersion (1). If in.PublishedAtUnix is 0, it defaults to
// the Manager's clock Unix timestamp. If in.ManifestSHA256 is empty, it is
// computed canonically; if non-empty, it must match the computed digest.
//
// On any validation or artifact verification error, Publish returns without
// writing any manifest or modifying CURRENT.
func (m *Manager) Publish(in GenerationManifest) (*GenerationManifest, error) {
	if m == nil {
		return nil, ErrClosed
	}
	m.pubMu.Lock()
	defer m.pubMu.Unlock()

	if m.closed.Load() {
		return nil, ErrClosed
	}

	cand := in.Clone()
	if cand.SchemaVersion == 0 {
		cand.SchemaVersion = SchemaVersion
	} else if cand.SchemaVersion != SchemaVersion {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrUnsupportedVersion, cand.SchemaVersion, SchemaVersion)
	}
	if cand.PublishedAtUnix < 0 {
		return nil, fmt.Errorf("%w: published_at_unix must be >= 0, got %d", ErrInvalidManifest, cand.PublishedAtUnix)
	}
	if cand.PublishedAtUnix == 0 {
		cand.PublishedAtUnix = max(m.clock().Unix(), 0)
	}

	if cand.Gen == 0 {
		return nil, fmt.Errorf("%w: gen must be >= 1", ErrInvalidManifest)
	}
	if m.currentGen == math.MaxUint64 {
		return nil, fmt.Errorf("%w: generation counter exhausted", ErrNonMonotonicGen)
	}
	if wantGen := m.currentGen + 1; cand.Gen != wantGen {
		return nil, fmt.Errorf("%w: got gen %d, want %d", ErrNonMonotonicGen, cand.Gen, wantGen)
	}

	if err := cand.validateBody(); err != nil {
		return nil, err
	}
	cand.normalizeCollections()
	computedSHA, err := cand.ComputeManifestSHA256()
	if err != nil {
		return nil, err
	}
	if cand.ManifestSHA256 != "" {
		if err := ValidateSHA256(cand.ManifestSHA256); err != nil {
			return nil, fmt.Errorf("%w: manifest_sha256: %w", ErrInvalidManifest, err)
		}
		if subtle.ConstantTimeCompare([]byte(cand.ManifestSHA256), []byte(computedSHA)) != 1 {
			return nil, fmt.Errorf("%w: manifest_sha256 mismatch: got %s, want %s",
				ErrChecksumMismatch, cand.ManifestSHA256, computedSHA)
		}
	} else {
		cand.ManifestSHA256 = computedSHA
	}

	for _, ref := range cand.allFileRefs() {
		if err := verifyFileRefInRoot(m.root, m.dirFile, ref); err != nil {
			return nil, err
		}
	}

	rawJSON, err := cand.MarshalCanonical()
	if err != nil {
		return nil, err
	}

	manifestName := ManifestFilename(cand.Gen)
	if _, statErr := m.root.Lstat(manifestName); statErr == nil {
		return nil, fmt.Errorf("%w: target manifest %s already exists", ErrCorruptManifest, manifestName)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, fmt.Errorf("manifest: lstat %q: %w", manifestName, statErr)
	}

	var beforeManifestRename, beforeCurrentRename func(string) error
	if m.hooks != nil && m.hooks.beforeManifestRename != nil {
		gen, fn := cand.Gen, m.hooks.beforeManifestRename
		beforeManifestRename = func(tmp string) error { return fn(gen, tmp) }
	}
	if m.hooks != nil && m.hooks.beforeCurrentRename != nil {
		gen, fn := cand.Gen, m.hooks.beforeCurrentRename
		beforeCurrentRename = func(tmp string) error { return fn(gen, tmp) }
	}

	if _, err := writeFileAtomic(m.root, m.dirFile, manifestName, rawJSON, beforeManifestRename); err != nil {
		return nil, err
	}
	if m.hooks != nil && m.hooks.afterManifestCommit != nil {
		if err := m.hooks.afterManifestCommit(cand.Gen); err != nil {
			return nil, err
		}
	}

	renamedCurrent, err := writeFileAtomic(m.root, m.dirFile, CurrentFilename, formatCurrentPointer(cand.Gen), beforeCurrentRename)
	if err != nil {
		if !renamedCurrent && !errors.Is(err, errSimulatedCrash) {
			_ = m.root.Remove(manifestName)
			_ = syncDirFile(m.dirFile)
		}
		if renamedCurrent {
			m.installPublished(cand)
		}
		return nil, err
	}

	m.installPublished(cand)
	return cand.Clone(), nil
}

func (m *Manager) installPublished(cand *GenerationManifest) {
	slot := newGenSlot(cand)
	m.mu.Lock()
	m.gens[cand.Gen] = slot
	m.currentGen = cand.Gen
	m.latestGen.Store(cand.Gen)
	m.mu.Unlock()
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
	slot := m.gens[m.currentGen]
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
	slot := m.gens[gen]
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
	out := make([]uint64, 0, len(m.gens))
	for gen := range m.gens {
		out = append(out, gen)
	}
	slices.Sort(out)
	return out, nil
}

// ActivePins returns the current active reader reference count for gen.
func (m *Manager) ActivePins(gen uint64) int64 {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	slot := m.gens[gen]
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
		LiveGenerations:               len(m.gens),
		TotalActivePins:               m.totalPins.Load(),
		RecoveredTempFiles:            m.recoveredTemps,
		RecoveredUncommittedManifests: m.recoveredUncommitted,
		Closed:                        m.closed.Load(),
	}
	m.mu.RUnlock()
	return st
}

// Verify re-reads MANIFEST-<gen>.json from disk and verifies its canonical
// ManifestSHA256 along with every referenced artifact's on-disk byte size and
// SHA-256 digest without following symlinks.
func (m *Manager) Verify(gen uint64) error {
	if m == nil || m.closed.Load() {
		return ErrClosed
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed.Load() {
		return ErrClosed
	}
	if _, ok := m.gens[gen]; !ok {
		return fmt.Errorf("%w: generation %d", ErrGenerationNotFound, gen)
	}
	_, err := m.loadAndVerifyManifestLocked(gen, nil)
	return err
}
