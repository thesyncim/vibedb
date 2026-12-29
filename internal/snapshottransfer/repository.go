package snapshottransfer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"os"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/migrationbudget"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/storeio"
)

type Limits struct {
	MaxArtifacts     int
	MaxArtifactBytes uint64
	MaxDiskBytes     uint64
	// Budget paces recovery and final artifact verification for a repository
	// owned by a physical migration node. It is optional for offline tools.
	Budget *migrationbudget.Budget
}

type record struct {
	descriptor Descriptor
	stage      string
	published  string
	offset     uint64
	stageBytes uint64
	complete   bool
	file       *os.File
	stageFile  *os.File
	cursorLive bool
	tempLive   bool
	readers    atomic.Uint32
	appendMu   sync.Mutex
	appending  bool
	finishMu   sync.Mutex
	finishing  bool
}

type repositoryFault uint8

const (
	faultAfterCursorTempSync repositoryFault = iota + 1
	faultAfterPublishRename
	faultAfterCursorRemove
	faultAfterPublishSync
	faultAfterReleaseRename
	faultAfterReleaseUnlink
	faultAfterReleaseSync
	faultAfterAbandonRename
	faultAfterAbandonUnlink
	faultAfterAbandonSync
)

type RepositoryStats struct {
	Artifacts        int
	Staged           int
	Published        int
	DiskBytes        uint64
	ArtifactCapacity int
	DiskCapacity     uint64
}

// PublishedArtifact is one independently opened, bounded view of authenticated
// artifact payload bytes. It excludes the repository descriptor prefix and can
// start only at an exact receiver resume offset.
type PublishedArtifact struct {
	file    *os.File
	section *io.SectionReader
	owner   *Repository
	hash    [sha256.Size]byte
}

func (a *PublishedArtifact) Read(p []byte) (int, error) {
	if a == nil || a.section == nil {
		return 0, io.EOF
	}
	return a.section.Read(p)
}

func (a *PublishedArtifact) Close() error {
	if a == nil || a.file == nil {
		return nil
	}
	err := a.file.Close()
	owner, hash := a.owner, a.hash
	a.file, a.section = nil, nil
	a.owner = nil
	if owner != nil {
		owner.releaseReader(hash)
	}
	return err
}

// Repository owns resumable artifact bytes but never activates them.
type Repository struct {
	mu         sync.RWMutex
	root       *os.Root
	lock       *os.File
	limits     Limits
	recordIdx  bytemap.Table[int]
	records    []*record
	recordFree []int
	diskBytes  uint64
	closed     bool
	verify     func(*os.File, Descriptor) error
	budget     *migrationbudget.Budget
	budgeted   bool
	fault      func(repositoryFault) error
	inflight   sync.WaitGroup
	exportSeq  atomic.Uint64
}

func OpenRepository(path string, limits Limits) (*Repository, error) {
	return openRepositoryWithBudget(path, limits, verifyReplicatedArtifact, true)
}

// AttachBudget associates a node-scoped budget with an already opened
// repository. It is idempotent for the same pointer and rejects attempts to
// mix physical-node owners on one repository.
func (r *Repository) AttachBudget(budget *migrationbudget.Budget) error {
	if r == nil {
		return ErrRepository
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrRepository
	}
	if budget == nil {
		return nil
	}
	if r.budget != nil && r.budget != budget {
		return ErrBound
	}
	r.budget = budget
	return nil
}

func openRepository(
	path string,
	limits Limits,
	verify func(*os.File, Descriptor) error,
) (*Repository, error) {
	return openRepositoryWithBudget(path, limits, verify, false)
}

func openRepositoryWithBudget(
	path string, limits Limits, verify func(*os.File, Descriptor) error, budgeted bool,
) (*Repository, error) {
	if path == "" || limits.MaxArtifacts <= 0 || limits.MaxArtifacts > 4096 ||
		limits.MaxArtifactBytes == 0 || limits.MaxDiskBytes < limits.MaxArtifactBytes || verify == nil {
		return nil, ErrBound
	}
	if limits.MaxArtifactBytes > math.MaxInt64-DescriptorBytes ||
		limits.MaxArtifactBytes > math.MaxUint64-DescriptorBytes-2*cursorBytes ||
		limits.MaxDiskBytes < limits.MaxArtifactBytes+DescriptorBytes+2*cursorBytes {
		return nil, ErrBound
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	lock, err := openRegular(root, "repository.lock", os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	if err = storeio.LockWriter(lock); err != nil {
		_ = lock.Close()
		_ = root.Close()
		return nil, errors.Join(ErrRepository, err)
	}
	r := &Repository{root: root, lock: lock, limits: limits,
		records: make([]*record, 0, limits.MaxArtifacts),
		verify:  verify, budget: limits.Budget, budgeted: budgeted}
	r.recordIdx.Reserve(limits.MaxArtifacts)
	if err := r.recover(); err != nil {
		_ = r.Close()
		return nil, err
	}
	return r, nil
}

func (rec *record) ownedBytes(includeCursor bool) uint64 {
	owned := uint64(DescriptorBytes) + rec.stageBytes
	if rec.complete {
		owned = uint64(DescriptorBytes) + rec.descriptor.ArtifactBytes
	}
	if includeCursor && rec.cursorLive {
		owned += cursorBytes
	}
	return owned
}

func prefixedArtifactName(prefix byte, hash [sha256.Size]byte) string {
	var encoded [2 + sha256.Size*2]byte
	encoded[0], encoded[1] = prefix, '-'
	hex.Encode(encoded[2:], hash[:])
	return string(encoded[:])
}

func artifactNames(hash [sha256.Size]byte) (stage, cursor, temporary, published string) {
	return prefixedArtifactName('s', hash), prefixedArtifactName('c', hash),
		prefixedArtifactName('t', hash), prefixedArtifactName('p', hash)
}

func deletingArtifactName(hash [sha256.Size]byte) string   { return prefixedArtifactName('d', hash) }
func abandoningArtifactName(hash [sha256.Size]byte) string { return prefixedArtifactName('a', hash) }

func parseArtifactName(name string) (kind byte, hash [sha256.Size]byte, ok bool) {
	if len(name) != 2+sha256.Size*2 || name[1] != '-' ||
		(name[0] != 's' && name[0] != 'c' && name[0] != 't' && name[0] != 'p' && name[0] != 'd' && name[0] != 'a') {
		return 0, hash, false
	}
	decoded, err := hex.Decode(hash[:], []byte(name[2:]))
	return name[0], hash, err == nil && decoded == sha256.Size
}

func (r *Repository) hasFault() bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	has := r.fault != nil
	r.mu.RUnlock()
	return has
}

func (r *Repository) inject(phase repositoryFault) error {
	if r.fault == nil {
		return nil
	}
	return r.fault(phase)
}

func (r *Repository) canAddDisk(bytes uint64) bool {
	return r.diskBytes <= r.limits.MaxDiskBytes && bytes <= r.limits.MaxDiskBytes-r.diskBytes
}

func (r *Repository) addDisk(bytes uint64) bool {
	if !r.canAddDisk(bytes) {
		return false
	}
	r.diskBytes += bytes
	return true
}

func (r *Repository) subtractDisk(bytes uint64) {
	if bytes > r.diskBytes {
		panic("snapshottransfer: disk accounting underflow")
	}
	r.diskBytes -= bytes
}

// ReadChunk returns published bytes only; staged artifacts are never served.
func (r *Repository) ReadChunk(d Descriptor, offset uint64, dst []byte) ([]byte, bool, error) {
	return r.readChunk(d, offset, d.ChunkBytes, dst)
}

// ReadChunkLimited is the paced variant used by a node-wide migration budget.
// It preserves the descriptor's advertised maximum while allowing a sender to
// issue a smaller wire/disk operation when its network burst is lower than the
// descriptor chunk size.
func (r *Repository) ReadChunkLimited(
	d Descriptor, offset uint64, limit uint32, dst []byte,
) ([]byte, bool, error) {
	if limit == 0 || limit > d.ChunkBytes {
		return dst[:0], false, ErrBound
	}
	return r.readChunk(d, offset, limit, dst)
}

func (r *Repository) recordGetLocked(hash [sha256.Size]byte) *record {
	idx, ok := r.recordIdx.Get(hash[:])
	if !ok {
		return nil
	}
	return r.records[idx]
}

func (r *Repository) recordPutLocked(hash [sha256.Size]byte, rec *record) {
	if idx, ok := r.recordIdx.Get(hash[:]); ok {
		r.records[idx] = rec
		return
	}
	var idx int
	if n := len(r.recordFree); n > 0 {
		idx = r.recordFree[n-1]
		r.recordFree = r.recordFree[:n-1]
		r.records[idx] = rec
	} else {
		idx = len(r.records)
		r.records = append(r.records, rec)
	}
	r.recordIdx.Put(hash[:], idx)
}

func (r *Repository) recordDeleteLocked(hash [sha256.Size]byte) {
	if idx, ok := r.recordIdx.Delete(hash[:]); ok {
		r.records[idx] = nil
		r.recordFree = append(r.recordFree, idx)
	}
}

func (r *Repository) recordCountLocked() int {
	return r.recordIdx.Len()
}

func (r *Repository) readChunk(d Descriptor, offset uint64, limit uint32, dst []byte) ([]byte, bool, error) {
	r.mu.RLock()
	rec := r.recordGetLocked(d.ArtifactHash)
	if r.closed || rec == nil || !rec.complete || rec.descriptor != d {
		r.mu.RUnlock()
		return dst[:0], false, ErrStaleFence
	}
	if offset > d.ArtifactBytes {
		r.mu.RUnlock()
		return dst[:0], false, ErrChunk
	}
	remaining := d.ArtifactBytes - offset
	if remaining == 0 {
		r.mu.RUnlock()
		return dst[:0], true, nil
	}
	want := min(uint64(limit), remaining)
	if cap(dst) < int(want) {
		r.mu.RUnlock()
		return dst[:0], false, ErrBound
	}
	f := rec.file
	if f == nil {
		r.mu.RUnlock()
		return dst[:0], false, ErrRepository
	}
	rec.readers.Add(1)
	r.inflight.Add(1)
	r.mu.RUnlock()

	dst = dst[:int(want)]
	_, err := f.ReadAt(dst, int64(DescriptorBytes)+int64(offset))

	rec.readers.Add(^uint32(0))
	r.inflight.Done()
	if err != nil {
		return dst[:0], false, err
	}
	return dst, offset+want == d.ArtifactBytes, nil
}

// OpenPublished opens an independent streaming payload view. Holding the
// repository lock only through fd acquisition keeps activation I/O from
// blocking unrelated bounded transfers while the immutable published inode
// remains pinned by the returned descriptor.
func (r *Repository) OpenPublished(d Descriptor, offset uint64) (*PublishedArtifact, error) {
	if r == nil || !d.Valid() || offset > d.ArtifactBytes {
		return nil, ErrDescriptor
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	rec := r.recordGetLocked(d.ArtifactHash)
	if r.closed || rec == nil || !rec.complete || rec.descriptor != d {
		return nil, ErrStaleFence
	}
	f, err := openRegular(r.root, rec.published, os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	rec.readers.Add(1)
	return &PublishedArtifact{file: f, section: io.NewSectionReader(
		f, int64(DescriptorBytes)+int64(offset), int64(d.ArtifactBytes-offset),
	), owner: r, hash: d.ArtifactHash}, nil
}

func (r *Repository) releaseReader(hash [sha256.Size]byte) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if rec := r.recordGetLocked(hash); rec != nil {
		rec.readers.Add(^uint32(0))
	}
}

// Manifest re-authenticates a published artifact and returns its detached
// replicated-state certificate. This cold control operation uses one bounded
// verifier buffer and retains no payload copy.
func (r *Repository) Manifest(d Descriptor) (replicatedstate.SnapshotArtifactManifest, error) {
	return r.ManifestContext(context.Background(), d)
}

// ManifestContext re-authenticates a published artifact with cancellation and
// node-budget pacing. It is used by cold learner installation before stage
// activation, where an unbounded full-artifact verification would otherwise
// bypass migration controls.
func (r *Repository) ManifestContext(ctx context.Context, d Descriptor) (replicatedstate.SnapshotArtifactManifest, error) {
	if ctx == nil {
		return replicatedstate.SnapshotArtifactManifest{}, migrationbudget.ErrInvalidConfig
	}
	r.mu.RLock()
	budget := r.budget
	r.mu.RUnlock()
	a, err := r.OpenPublished(d, 0)
	if err != nil {
		return replicatedstate.SnapshotArtifactManifest{}, err
	}
	defer a.Close()
	var reader io.Reader = a
	if budget != nil {
		reader = budgetedReader{ctx: ctx, budget: budget, reader: a, cost: verifyReadCost}
	}
	manifest, err := replicatedstate.VerifySnapshotArtifact(reader, replicatedstate.SnapshotArtifactCallbacks{})
	if err != nil || manifest.EncodedBytes != d.ArtifactBytes {
		return replicatedstate.SnapshotArtifactManifest{}, errors.Join(ErrDescriptor, err)
	}
	return manifest, nil
}

func (r *Repository) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	lock, root := r.lock, r.root
	r.mu.Unlock()
	// Final artifact verification, stage appends, and chunk reads run without
	// r.mu so that foreground operations remain responsive. Wait before closing
	// per-record file handles and the directory root they may still be using.
	r.inflight.Wait()
	r.mu.Lock()
	var fileErr error
	for _, rec := range r.records {
		if rec == nil {
			continue
		}
		if rec.file != nil {
			fileErr = errors.Join(fileErr, rec.file.Close())
			rec.file = nil
		}
		if rec.stageFile != nil {
			fileErr = errors.Join(fileErr, rec.stageFile.Close())
			rec.stageFile = nil
		}
	}
	_ = r.recordIdx.Close()
	r.lock, r.root = nil, nil
	r.mu.Unlock()
	return errors.Join(fileErr, storeio.UnlockWriter(lock), lock.Close(), root.Close())
}

func (r *Repository) Stats() RepositoryStats {
	if r == nil {
		return RepositoryStats{}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	stats := RepositoryStats{Artifacts: r.recordCountLocked(), DiskBytes: r.diskBytes,
		ArtifactCapacity: r.limits.MaxArtifacts, DiskCapacity: r.limits.MaxDiskBytes}
	for _, rec := range r.records {
		if rec == nil {
			continue
		}
		if rec.complete {
			stats.Published++
		} else {
			stats.Staged++
		}
	}
	return stats
}

func writeFull(w io.Writer, b []byte) error {
	for len(b) != 0 {
		n, err := w.Write(b)
		if n < 0 || n > len(b) {
			return io.ErrShortWrite
		}
		b = b[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func openRegular(root *os.Root, name string, flags int, mode os.FileMode) (*os.File, error) {
	return openRegularWithErr(root, name, flags, mode, flags&os.O_CREATE == 0, ErrRepository)
}

func openRegularWithErr(root *os.Root, name string, flags int, mode os.FileMode, checkBefore bool, invalidErr error) (*os.File, error) {
	var before os.FileInfo
	var beforeErr error
	if checkBefore {
		before, beforeErr = root.Lstat(name)
		if beforeErr != nil && !errors.Is(beforeErr, os.ErrNotExist) {
			return nil, beforeErr
		}
		if beforeErr == nil && !before.Mode().IsRegular() {
			return nil, invalidErr
		}
		if beforeErr != nil && flags&os.O_CREATE == 0 {
			return nil, beforeErr
		}
	}
	f, err := root.OpenFile(name, flags, mode)
	if err != nil {
		return nil, err
	}
	opened, openErr := f.Stat()
	entry, entryErr := root.Lstat(name)
	stable := openErr == nil && entryErr == nil && opened.Mode().IsRegular() && entry.Mode().IsRegular() && os.SameFile(opened, entry)
	if before != nil {
		stable = stable && os.SameFile(before, entry)
	}
	if !stable {
		_ = f.Close()
		return nil, errors.Join(invalidErr, openErr, entryErr)
	}
	return f, nil
}
