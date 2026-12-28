package manifest

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/corpus/internal/corpusio"
	"github.com/thesyncim/vibedb/internal/bytemap"
)

const (
	pinRegistryLockName = ".registry.lock"
	pinFileSuffix       = ".pin"
	readerRetryLimit    = 8
)

func pinRegistryLockPath() string { return PinsDirname + "/" + pinRegistryLockName }

func pinFilePath(name string) string { return PinsDirname + "/" + name }

// parsePinFilename parses "<gen>-<16 lowercase hex>.pin".
func parsePinFilename(name string) (uint64, bool) {
	stem, ok := strings.CutSuffix(name, pinFileSuffix)
	if !ok {
		return 0, false
	}
	genStr, nonce, ok := strings.Cut(stem, "-")
	if !ok || len(nonce) != 16 || genStr == "" || genStr[0] == '0' {
		return 0, false
	}
	for i := 0; i < len(nonce); i++ {
		c := nonce[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return 0, false
		}
	}
	gen, err := strconv.ParseUint(genStr, 10, 64)
	if err != nil || gen == 0 {
		return 0, false
	}
	return gen, true
}

// ensurePinsDir creates pins/ if needed and verifies it is a real directory.
func ensurePinsDir(root *os.Root) error {
	if err := root.Mkdir(PinsDirname, 0o750); err != nil && !errors.Is(err, os.ErrExist) {
		return fmt.Errorf("manifest: create %s: %w", PinsDirname, err)
	}
	info, err := root.Lstat(PinsDirname)
	if err != nil {
		return fmt.Errorf("manifest: lstat %s: %w", PinsDirname, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: %q is not a real directory", ErrUnsafePath, PinsDirname)
	}
	return nil
}

// openPinRegistry opens (creating if needed) the pin registry lock file.
//
// Several processes may create the file at the same instant. Some kernels
// report a transient "not found" to the loser of a concurrent create, so the
// open is retried: first as a plain open, then as an exclusive create whose
// "already exists" outcome loops back to the plain open.
func openPinRegistry(root *os.Root) (*os.File, error) {
	if err := ensurePinsDir(root); err != nil {
		return nil, err
	}
	rel := pinRegistryLockPath()
	var lastErr error
	for range 64 {
		f, err := openPinsFile(root, rel, os.O_RDWR)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("manifest: open pin registry lock: %w", err)
		}
		f, err = openPinsFile(root, rel, os.O_RDWR|os.O_CREATE|os.O_EXCL)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, os.ErrExist) && !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("manifest: create pin registry lock: %w", err)
		}
		lastErr = err
	}
	return nil, fmt.Errorf("manifest: open pin registry lock: %w", lastErr)
}

// Reader is a read-only, cross-process view of a manifest directory for a
// process that serves queries while another process owns the Manager.
//
// OpenReader never acquires the exclusive writer lock, never runs crash
// recovery, and never creates, renames, or removes a manifest, CURRENT,
// GEN_HWM, or artifact. Its only writes are its own pin files under pins/.
//
// A pin taken through Pin or PinLatest is a file under pins/ kept under a
// shared advisory lock for the pin's lifetime, so the writer's CollectGarbage
// (in any process) retains that generation and its artifacts. If the reading
// process dies, the kernel drops the lock and the next CollectGarbage removes
// the stale pin file.
type Reader struct {
	dir              string
	root             *os.Root
	dirFile          *os.File
	maxManifestBytes int64

	mu         sync.Mutex
	ioMu       sync.RWMutex
	closed     bool
	activePins int
}

// OpenReader opens an existing manifest directory read-only. Only
// WithMaxManifestBytes among the OpenOptions affects a Reader.
func OpenReader(dir string, opts ...OpenOption) (*Reader, error) {
	if dir == "" {
		return nil, fmt.Errorf("%w: empty directory path", ErrInvalidConfig)
	}
	cfg := resolveOpenConfig(opts)
	if cfg.maxManifestBytes <= 0 || cfg.maxManifestBytes > MaxAllowedManifestBytes {
		return nil, fmt.Errorf("%w: maxManifestBytes must be in [1, %d], got %d",
			ErrInvalidConfig, MaxAllowedManifestBytes, cfg.maxManifestBytes)
	}
	root, dirFile, err := openExistingRoot(dir)
	if err != nil {
		return nil, err
	}
	return &Reader{
		dir:              dir,
		root:             root,
		dirFile:          dirFile,
		maxManifestBytes: cfg.maxManifestBytes,
	}, nil
}

// Dir returns the directory path r was opened with.
func (r *Reader) Dir() string {
	if r == nil {
		return ""
	}
	return r.dir
}

func (r *Reader) checkOpen() error {
	if r == nil {
		return ErrClosed
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}
	return nil
}

// readCurrent reads CURRENT and fails closed when it is behind GEN_HWM. A
// CURRENT that is ahead of GEN_HWM is an in-flight publication and is valid.
//
// The writer advances CURRENT before GEN_HWM and neither ever moves backward,
// so the mark is read first: any CURRENT read afterwards is at least the value
// CURRENT had when the mark was read, which was at least the mark. Reading in
// the other order would let a publication that lands between the two reads
// look like a regression.
func (r *Reader) readCurrent() (uint64, error) {
	hwm, hwmPresent, err := readGenHWM(r.root, r.dirFile)
	if err != nil {
		return 0, err
	}
	raw, err := readBoundedRegularFile(r.root, r.dirFile, CurrentFilename, maxCurrentFileBytes)
	hasCurrent := true
	var gen uint64
	if err != nil {
		if !errors.Is(err, ErrMissingArtifact) {
			return 0, err
		}
		hasCurrent = false
	} else if gen, err = parseCurrentPointer(raw); err != nil {
		return 0, err
	}
	if err := checkNotRegressed(hasCurrent, gen, hwmPresent, hwm); err != nil {
		return 0, err
	}
	if !hasCurrent {
		return 0, ErrNoGeneration
	}
	return gen, nil
}

func (r *Reader) loadManifest(gen uint64) (*GenerationManifest, error) {
	name := ManifestFilename(gen)
	raw, err := readBoundedRegularFile(r.root, r.dirFile, name, r.maxManifestBytes)
	if err != nil {
		if errors.Is(err, ErrMissingArtifact) {
			return nil, fmt.Errorf("%w: generation %d", ErrGenerationNotFound, gen)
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
	return parsed, nil
}

// CurrentGen re-reads CURRENT and returns the published generation number.
// It returns ErrNoGeneration before the first publication and
// ErrGenerationRegressed when CURRENT is behind GEN_HWM.
func (r *Reader) CurrentGen() (uint64, error) {
	if r == nil {
		return 0, ErrClosed
	}
	r.ioMu.RLock()
	defer r.ioMu.RUnlock()
	if err := r.checkOpen(); err != nil {
		return 0, err
	}
	return r.readCurrent()
}

// Latest returns the currently published manifest without pinning it. The
// artifacts it references may be collected at any time; use PinLatest to read
// them.
func (r *Reader) Latest() (*GenerationManifest, error) {
	if r == nil {
		return nil, ErrClosed
	}
	r.ioMu.RLock()
	defer r.ioMu.RUnlock()
	if err := r.checkOpen(); err != nil {
		return nil, err
	}
	var lastErr error
	for range readerRetryLimit {
		gen, err := r.readCurrent()
		if err != nil {
			return nil, err
		}
		m, err := r.loadManifest(gen)
		if err == nil {
			return m, nil
		}
		if !errors.Is(err, ErrGenerationNotFound) {
			return nil, err
		}
		lastErr = err // CURRENT advanced and the old generation was collected.
	}
	return nil, lastErr
}

// PinLatest pins the currently published generation across processes.
func (r *Reader) PinLatest() (*ReaderPin, error) { return r.pin(0, true) }

// Pin pins the retained generation gen across processes. It returns
// ErrGenerationNotFound if gen was never published or is already collected.
func (r *Reader) Pin(gen uint64) (*ReaderPin, error) {
	if gen == 0 {
		return nil, fmt.Errorf("%w: generation 0", ErrGenerationNotFound)
	}
	return r.pin(gen, false)
}

func (r *Reader) pin(gen uint64, latest bool) (*ReaderPin, error) {
	if !crossProcessPinsSupported {
		return nil, ErrReaderUnsupported
	}
	if r == nil {
		return nil, ErrClosed
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, ErrClosed
	}
	r.activePins++
	r.mu.Unlock()
	pin, err := r.pinLocked(gen, latest)
	if err != nil {
		r.mu.Lock()
		r.activePins--
		r.mu.Unlock()
		return nil, err
	}
	return pin, nil
}

// pinLocked registers the pin while sharing the registry lock. The writer's
// CollectGarbage takes the same lock exclusively from its pin scan through
// artifact removal, so a generation observed here cannot be collected between
// reading CURRENT and the pin file becoming visible and locked.
func (r *Reader) pinLocked(gen uint64, latest bool) (*ReaderPin, error) {
	registry, err := openPinRegistry(r.root)
	if err != nil {
		return nil, err
	}
	defer func() { _ = registry.Close() }()
	if err := lockFileShared(registry); err != nil {
		return nil, fmt.Errorf("manifest: lock pin registry: %w", err)
	}
	defer func() { _ = unlockFile(registry) }()

	if latest {
		if gen, err = r.readCurrent(); err != nil {
			return nil, err
		}
	}

	var (
		pinFile *os.File
		pinName string
	)
	for range 16 {
		var nonce [8]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return nil, fmt.Errorf("manifest: generate pin name: %w", err)
		}
		pinName = strconv.FormatUint(gen, 10) + "-" + hex.EncodeToString(nonce[:]) + pinFileSuffix
		f, err := openPinsFile(r.root, pinFilePath(pinName), os.O_RDWR|os.O_CREATE|os.O_EXCL)
		if err == nil {
			pinFile = f
			break
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("manifest: create pin file: %w", err)
		}
	}
	if pinFile == nil {
		return nil, fmt.Errorf("manifest: create pin file for generation %d: exhausted unique names", gen)
	}
	abandon := func() {
		_ = unlockFile(pinFile)
		_ = pinFile.Close()
		_ = r.root.Remove(pinFilePath(pinName))
	}
	if err := lockFileShared(pinFile); err != nil {
		abandon()
		return nil, fmt.Errorf("manifest: lock pin file: %w", err)
	}
	m, err := r.loadManifest(gen)
	if err != nil {
		abandon()
		return nil, err
	}
	refs := m.allFileRefs()
	var refIdx bytemap.Table[uint32]
	if len(refs) > 0 {
		refIdx.Reserve(len(refs))
	}
	for i, ref := range refs {
		refIdx.PutString(ref.path, uint32(i))
	}
	return &ReaderPin{reader: r, manifest: m, refs: refs, refIdx: refIdx, file: pinFile, name: pinName}, nil
}

// Close closes r. It returns ErrPinsActive (leaving r open) while any
// ReaderPin taken through r is unreleased.
func (r *Reader) Close() error {
	if r == nil {
		return nil
	}
	r.ioMu.Lock()
	defer r.ioMu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	if r.activePins > 0 {
		return fmt.Errorf("%w: %d active pins", ErrPinsActive, r.activePins)
	}
	r.closed = true
	return errors.Join(r.dirFile.Close(), r.root.Close())
}

// ReaderPin is a cross-process pin on one immutable generation. Call Release
// when finished; Release is idempotent.
type ReaderPin struct {
	reader   *Reader
	manifest *GenerationManifest
	refs     []fileRef
	refIdx   bytemap.Table[uint32]
	file     *os.File
	name     string
	released atomic.Bool
	mu       sync.RWMutex
}

// Gen returns the pinned generation number, or 0 if p is nil.
func (p *ReaderPin) Gen() uint64 {
	if p == nil {
		return 0
	}
	return p.manifest.Gen
}

// Released reports whether p has been released.
func (p *ReaderPin) Released() bool { return p == nil || p.released.Load() }

// Manifest returns a deep copy of the pinned manifest, or nil once released.
func (p *ReaderPin) Manifest() *GenerationManifest {
	if p.Released() {
		return nil
	}
	return p.manifest.Clone()
}

// OpenArtifact opens relPath read-only without following symbolic links. Only
// paths referenced by the pinned generation may be opened, and the file's size
// must match the manifest.
func (p *ReaderPin) OpenArtifact(relPath string) (*os.File, error) {
	if p.Released() {
		return nil, ErrPinReleased
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.released.Load() {
		return nil, ErrPinReleased
	}
	idx, pinned := p.refIdx.GetString(relPath)
	if !pinned {
		return nil, fmt.Errorf("%w: %q is not referenced by generation %d",
			ErrMissingArtifact, relPath, p.manifest.Gen)
	}
	ref := p.refs[idx]
	f, info, err := openRegularReadOnly(p.reader.root, p.reader.dirFile, relPath)
	if err != nil {
		return nil, err
	}
	if info.Size() != ref.sizeBytes {
		_ = f.Close()
		return nil, fmt.Errorf("%s (%q): %w: got %d, want %d",
			ref.role, relPath, ErrSizeMismatch, info.Size(), ref.sizeBytes)
	}
	return f, nil
}

// Verify re-reads every artifact referenced by the pinned generation and
// checks its exact size and SHA-256 digest.
func (p *ReaderPin) Verify() error {
	if p.Released() {
		return ErrPinReleased
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.released.Load() {
		return ErrPinReleased
	}
	for _, ref := range p.refs {
		if _, err := verifyFileRefInRoot(p.reader.root, p.reader.dirFile, ref, false); err != nil {
			return err
		}
	}
	return nil
}

// Release drops the pin: it unlocks and removes the pin file. Release is safe
// for concurrent calls and idempotent.
func (p *ReaderPin) Release() error {
	if p == nil || !p.released.CompareAndSwap(false, true) {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	// Unlink before unlocking so the writer never observes an unlocked pin
	// file that still belongs to a live reader.
	rmErr := p.reader.root.Remove(pinFilePath(p.name))
	if errors.Is(rmErr, os.ErrNotExist) {
		rmErr = nil
	}
	unlockErr := unlockFile(p.file)
	closeErr := p.file.Close()
	p.reader.mu.Lock()
	p.reader.activePins--
	p.reader.mu.Unlock()
	return errors.Join(unlockErr, closeErr, rmErr)
}

// externalPins is the writer's view of cross-process reader pins, taken while
// owning the pin registry lock exclusively.
type externalPins struct {
	registry     *os.File
	pinned       corpusio.U64Table[int]
	staleRemoved int
}

// release drops the exclusive registry lock.
func (e *externalPins) release() {
	if e == nil || e.registry == nil {
		return
	}
	_ = unlockFile(e.registry)
	_ = e.registry.Close()
	e.registry = nil
}

// lockExternalPins takes the pin registry lock exclusively, counts pin files
// still locked by a live reader per generation, and removes pin files whose
// owner is gone. The caller must call release once artifact removal is done.
func (m *Manager) lockExternalPins() (*externalPins, error) {
	ext := &externalPins{}
	if !crossProcessPinsSupported {
		return ext, nil
	}
	registry, err := openPinRegistry(m.root)
	if err != nil {
		return nil, err
	}
	if err := lockFileExclusive(registry); err != nil {
		_ = registry.Close()
		return nil, fmt.Errorf("manifest: lock pin registry: %w", err)
	}
	ext.registry = registry

	entries, err := fs.ReadDir(m.root.FS(), PinsDirname)
	if err != nil {
		ext.release()
		return nil, fmt.Errorf("manifest: list %s: %w", PinsDirname, err)
	}
	for _, entry := range entries {
		gen, ok := parsePinFilename(entry.Name())
		if !ok {
			continue
		}
		rel := pinFilePath(entry.Name())
		f, err := openPinsFile(m.root, rel, os.O_RDWR)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			ext.release()
			return nil, fmt.Errorf("manifest: open pin file %q: %w", rel, err)
		}
		owned, lockErr := tryLockFileExclusive(f)
		if lockErr != nil {
			_ = f.Close()
			ext.release()
			return nil, fmt.Errorf("manifest: probe pin file %q: %w", rel, lockErr)
		}
		if !owned {
			n, _ := ext.pinned.Get(gen)
			ext.pinned.Put(gen, n+1)
			_ = f.Close()
			continue
		}
		// No live reader locks this pin: its owner exited without releasing.
		rmErr := m.root.Remove(rel)
		_ = unlockFile(f)
		_ = f.Close()
		if rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			ext.release()
			return nil, fmt.Errorf("manifest: remove stale pin file %q: %w", rel, rmErr)
		}
		ext.staleRemoved++
	}
	return ext, nil
}
