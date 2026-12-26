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

func defaultOpenConfig() openConfig {
	return openConfig{
		clock:              time.Now,
		maxManifestBytes:   DefaultMaxManifestBytes,
		stagingGracePeriod: DefaultStagingGracePeriod,
	}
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

type verifiedArtifactKey struct {
	path      string
	sizeBytes int64
	sha256    string
}

type liveArtifactMeta struct {
	path      string
	gen       uint64
	sizeBytes int64
	sha256    string
	info      os.FileInfo
}

type liveArtifactIndex struct {
	byPath bytemap.Table[uint32]
	byFold bytemap.Table[uint32]
	metas  []liveArtifactMeta
}

func (idx *liveArtifactIndex) lookupPath(relPath string) (liveArtifactMeta, bool) {
	i, ok := idx.byPath.GetString(relPath)
	if !ok {
		return liveArtifactMeta{}, false
	}
	return idx.metas[i], true
}

func (idx *liveArtifactIndex) lookupFold(relPath string) (liveArtifactMeta, bool) {
	var buf [128]byte
	foldedBytes, foldedStr := foldPathKey(buf[:], relPath)
	var i uint32
	var ok bool
	if foldedStr != "" {
		i, ok = idx.byFold.GetString(foldedStr)
	} else {
		i, ok = idx.byFold.Get(foldedBytes)
	}
	if !ok {
		return liveArtifactMeta{}, false
	}
	return idx.metas[i], true
}

type verifiedArtifactCache struct {
	byPath  bytemap.Table[uint32]
	entries []verifiedArtifactEntry
}

type verifiedArtifactEntry struct {
	sizeBytes int64
	sha256    string
	info      os.FileInfo
}

func (c *verifiedArtifactCache) lookup(ref fileRef) (os.FileInfo, bool) {
	if c == nil {
		return nil, false
	}
	i, ok := c.byPath.GetString(ref.path)
	if !ok {
		return nil, false
	}
	e := c.entries[i]
	if e.sizeBytes != ref.sizeBytes || e.sha256 != ref.sha256 {
		return nil, false
	}
	return e.info, true
}

func (c *verifiedArtifactCache) store(ref fileRef, info os.FileInfo) {
	if c == nil {
		return
	}
	entry := verifiedArtifactEntry{
		sizeBytes: ref.sizeBytes,
		sha256:    ref.sha256,
		info:      info,
	}
	if i, ok := c.byPath.GetString(ref.path); ok {
		c.entries[i] = entry
		return
	}
	c.byPath.PutString(ref.path, uint32(len(c.entries)))
	c.entries = append(c.entries, entry)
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
	gens           map[uint64]*genSlot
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
	cfg := defaultOpenConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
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
		gens:               make(map[uint64]*genSlot),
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
		upper := strings.ToUpper(name)
		if !strings.HasPrefix(upper, ManifestPrefix) || !strings.HasSuffix(upper, ".JSON") {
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
		m.gens[gen] = newGenSlot(parsed, pathInfos)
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

// Publish validates in, enforces cross-generation immutability and case-fold
// path safety, verifies and fsyncs every newly staged relative artifact file
// and its parent directory chain (via O_NOFOLLOW, exact SizeBytes, and exact
// SHA-256), round-trip verifies canonical JSON encoding, writes
// MANIFEST-<gen>.json atomically, fsyncs the directory, and atomically
// updates CURRENT to point to <gen>.
//
// in.Gen must strictly equal CurrentGen()+1; once CURRENT durably names in.Gen,
// GEN_HWM is advanced to it so the number can never be published again. A
// manifest carrying RollbackMeta must reference the exact closure of the live
// generation it names. If in.SchemaVersion is 0, it
// defaults to SchemaVersion (1). If in.PublishedAtUnix is 0, it defaults to
// the Manager's clock Unix timestamp. If in.ManifestSHA256 is empty, it is
// computed canonically; if non-empty, it must match the computed digest.
//
// Any post-rename directory fsync failure poisons the Manager with
// ErrManagerPoisoned until Close and Open run crash recovery.
func (m *Manager) Publish(in GenerationManifest) (*GenerationManifest, error) {
	if m == nil {
		return nil, ErrClosed
	}
	m.pubMu.Lock()
	defer m.pubMu.Unlock()

	if m.closed.Load() {
		return nil, ErrClosed
	}
	if perr := m.checkPoisoned(); perr != nil {
		return nil, perr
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
	if err := m.checkRollbackTarget(cand); err != nil {
		return nil, err
	}
	cand.normalizeTables()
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

	// Snapshot live artifact immutability and case-folding index.
	liveIdx := m.snapshotLiveArtifacts()

	refs := cand.allFileRefs()
	for _, ref := range refs {
		if existing, ok := liveIdx.lookupPath(ref.path); ok {
			if existing.sizeBytes != ref.sizeBytes || existing.sha256 != ref.sha256 {
				return nil, fmt.Errorf("%w: path %q already pinned by generation %d with different size or sha256",
					ErrImmutableArtifactConflict, ref.path, existing.gen)
			}
		}
		if existing, ok := liveIdx.lookupFold(ref.path); ok && existing.path != ref.path {
			return nil, fmt.Errorf("%w: path %q collides case-insensitively with live path %q",
				ErrInvalidManifest, ref.path, existing.path)
		}
	}

	var syncHook func(string) error
	if m.hooks != nil {
		syncHook = m.hooks.onDirSync
	}

	// Verify every referenced artifact on disk and fsync any artifact not
	// already durable in a live generation.
	var pathInfos pathInfoSet
	pathInfos.reserve(len(refs))
	seenPaths := make([]string, 0, len(refs))
	var newlyDurablePaths []string
	var verifiedThisPublish bytemap.Set
	if len(refs) > 0 {
		verifiedThisPublish.Reserve(len(refs))
	}
	for _, ref := range refs {
		if !verifiedThisPublish.AddString(ref.path) {
			continue
		}
		existing, alreadyDurable := liveIdx.lookupPath(ref.path)
		needSync := !alreadyDurable
		info, err := verifyFileRefInRoot(m.root, m.dirFile, ref, needSync)
		if err != nil {
			return nil, err
		}
		// Guard against NFC/NFD or filesystem-level aliases to a differently
		// spelled live artifact path (for example on macOS APFS).
		for _, meta := range liveIdx.metas {
			if meta.path != ref.path && meta.info != nil && os.SameFile(info, meta.info) {
				return nil, fmt.Errorf("%w: path %q aliases live artifact %q",
					ErrInvalidManifest, ref.path, meta.path)
			}
		}
		for i, seenPath := range seenPaths {
			seenInfo := pathInfos.infos[i]
			if seenPath != ref.path && seenInfo != nil && os.SameFile(info, seenInfo) {
				return nil, fmt.Errorf("%w: path %q aliases artifact %q within generation %d",
					ErrInvalidManifest, ref.path, seenPath, cand.Gen)
			}
		}
		if alreadyDurable && existing.info != nil && !os.SameFile(info, existing.info) {
			// Same path replaced by a new inode with identical verified bytes:
			// fsync the new inode and its parent directory chain to be safe.
			if err := verifyAndSyncExisting(m.root, m.dirFile, ref); err != nil {
				return nil, err
			}
			newlyDurablePaths = append(newlyDurablePaths, ref.path)
		} else if needSync {
			newlyDurablePaths = append(newlyDurablePaths, ref.path)
		}
		pathInfos.set(ref.path, info)
		seenPaths = append(seenPaths, ref.path)
	}
	if len(newlyDurablePaths) > 0 {
		if err := syncSubdirChain(m.root, m.dirFile, newlyDurablePaths, syncHook); err != nil {
			return nil, err
		}
	}

	rawJSON, err := cand.MarshalCanonical()
	if err != nil {
		return nil, err
	}
	roundTripped, err := ParseManifestJSON(rawJSON)
	if err != nil || !manifestsEqual(roundTripped, cand) {
		if err != nil {
			return nil, fmt.Errorf("%w: canonical round-trip check failed: %w", ErrInvalidManifest, err)
		}
		return nil, fmt.Errorf("%w: canonical round-trip changed manifest content", ErrInvalidManifest)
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

	renamedManifest, err := writeFileAtomic(m.root, m.dirFile, manifestName, rawJSON, beforeManifestRename, syncHook)
	if err != nil {
		if renamedManifest {
			m.setPoison(err)
			return nil, fmt.Errorf("%w: %w", ErrManagerPoisoned, err)
		}
		return nil, err
	}
	if m.hooks != nil && m.hooks.afterManifestCommit != nil {
		if err := m.hooks.afterManifestCommit(cand.Gen); err != nil {
			return nil, err
		}
	}

	renamedCurrent, err := writeFileAtomic(m.root, m.dirFile, CurrentFilename, formatCurrentPointer(cand.Gen), beforeCurrentRename, syncHook)
	if err != nil {
		if renamedCurrent {
			// CURRENT was renamed on disk but dir fsync failed: poison the
			// manager instead of installing in memory or deleting manifestName.
			m.setPoison(err)
			return nil, fmt.Errorf("%w: %w", ErrManagerPoisoned, err)
		}
		if !errors.Is(err, errSimulatedCrash) {
			rmErr := m.root.Remove(manifestName)
			if rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				rbErr := fmt.Errorf("manifest: rollback remove %s: %w", manifestName, rmErr)
				m.setPoison(rbErr)
				return nil, errors.Join(err, fmt.Errorf("%w: %w", ErrManagerPoisoned, rbErr))
			}
			if syncErr := syncDirFile(m.dirFile, "rollback:"+manifestName, syncHook); syncErr != nil {
				rbErr := fmt.Errorf("manifest: rollback fsync after removing %s: %w", manifestName, syncErr)
				m.setPoison(rbErr)
				return nil, errors.Join(err, fmt.Errorf("%w: %w", ErrManagerPoisoned, rbErr))
			}
		}
		return nil, err
	}

	// CURRENT now durably names cand.Gen, so the number is consumed forever.
	// Failing to record that leaves the directory correct (Open repairs a mark
	// that is behind CURRENT) but this Manager can no longer vouch for it.
	var hwmErr error
	if m.hooks != nil && m.hooks.beforeHWMAdvance != nil {
		hwmErr = m.hooks.beforeHWMAdvance(cand.Gen)
	}
	if hwmErr == nil {
		hwmErr = writeGenHWM(m.root, m.dirFile, cand.Gen)
	}
	if hwmErr != nil {
		m.setPoison(hwmErr)
		return nil, fmt.Errorf("%w: %w", ErrManagerPoisoned, hwmErr)
	}
	m.genHWM.Store(cand.Gen)

	m.installPublished(cand, &pathInfos)
	return cand.Clone(), nil
}

func verifyAndSyncExisting(root *os.Root, dirFile *os.File, ref fileRef) error {
	_, err := verifyFileRefInRoot(root, dirFile, ref, true)
	return err
}

func (m *Manager) snapshotLiveArtifacts() liveArtifactIndex {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var idx liveArtifactIndex
	var foldBuf [128]byte
	for gen, slot := range m.gens {
		for _, ref := range slot.manifest.allFileRefs() {
			var metaIdx uint32
			if existingIdx, exists := idx.byPath.GetString(ref.path); !exists {
				fi, _ := slot.pathInfo(ref.path)
				metaIdx = uint32(len(idx.metas))
				idx.metas = append(idx.metas, liveArtifactMeta{
					path:      ref.path,
					gen:       gen,
					sizeBytes: ref.sizeBytes,
					sha256:    ref.sha256,
					info:      fi,
				})
				idx.byPath.PutString(ref.path, metaIdx)
			} else {
				metaIdx = existingIdx
			}
			foldedBytes, foldedStr := foldPathKey(foldBuf[:], ref.path)
			if foldedStr != "" {
				if !idx.byFold.HasString(foldedStr) {
					idx.byFold.PutString(foldedStr, metaIdx)
				}
			} else if !idx.byFold.Has(foldedBytes) {
				idx.byFold.Put(foldedBytes, metaIdx)
			}
		}
	}
	return idx
}

func (m *Manager) installPublished(cand *GenerationManifest, pathInfos *pathInfoSet) {
	slot := newGenSlot(cand, pathInfos)
	m.mu.Lock()
	m.gens[cand.Gen] = slot
	m.currentGen = cand.Gen
	m.latestGen.Store(cand.Gen)
	for _, p := range slot.paths {
		m.pendingGCPaths.DeleteString(p)
	}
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
		GenHWM:                        m.genHWM.Load(),
		LiveGenerations:               len(m.gens),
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
