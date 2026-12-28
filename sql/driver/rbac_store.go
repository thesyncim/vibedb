package driver

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	scramDefaultIterations = 4096
	scramMinSaltBytes      = 16
	maxRBACSnapshotBytes   = 4 << 20
)

var (
	// ErrRBACCASConflict reports a SaveCAS generation mismatch. Callers should
	// reload the latest RBACCatalogSnapshot and retry their mutation.
	ErrRBACCASConflict = errors.New("vibedb: RBAC catalog CAS conflict")
	// ErrCorruptRBACState reports a persisted RBAC snapshot that failed
	// checksum, JSON, or invariant validation.
	ErrCorruptRBACState = errors.New("vibedb: corrupt RBAC catalog state")
	// ErrInvalidRBACConfig reports an invalid RBAC store configuration.
	ErrInvalidRBACConfig = errors.New("vibedb: invalid RBAC store configuration")
)

// RBACStore provides linearizable CAS-versioned persistence for
// RBACCatalogSnapshot across restarts and across multiple cluster gateways.
type RBACStore interface {
	// Load returns the current persisted snapshot, or an empty Generation-0
	// snapshot when nothing has been persisted yet.
	Load(ctx context.Context) (RBACCatalogSnapshot, error)
	// SaveCAS atomically commits next iff the current persisted generation equals
	// expectedGen (0 for initial creation) and next.Generation == expectedGen+1.
	// On a generation mismatch it returns (observed, ErrRBACCASConflict).
	SaveCAS(ctx context.Context, expectedGen uint64, next RBACCatalogSnapshot) (RBACCatalogSnapshot, error)
	// Generation returns the current persisted generation (0 if absent).
	Generation(ctx context.Context) (uint64, error)
}

// MemoryRBACStore is a thread-safe in-memory CAS RBACStore for unit tests and
// ephemeral clusters. Reads (Generation, Load) use immutable RCU snapshots.
type MemoryRBACStore struct {
	mu      sync.RWMutex
	snap    RBACCatalogSnapshot
	snapPtr atomic.Pointer[RBACCatalogSnapshot]
}

// NewMemoryRBACStore constructs an empty Generation-0 MemoryRBACStore.
func NewMemoryRBACStore() *MemoryRBACStore {
	return &MemoryRBACStore{}
}

// Load implements RBACStore.
func (s *MemoryRBACStore) Load(ctx context.Context) (RBACCatalogSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return RBACCatalogSnapshot{}, ctx.Err()
	}
	if p := s.snapPtr.Load(); p != nil {
		return p.Clone(), nil
	}
	return RBACCatalogSnapshot{}, nil
}

// Generation implements RBACStore.
func (s *MemoryRBACStore) Generation(ctx context.Context) (uint64, error) {
	if ctx != nil && ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if p := s.snapPtr.Load(); p != nil {
		return p.Generation, nil
	}
	return 0, nil
}

// SaveCAS implements RBACStore.
func (s *MemoryRBACStore) SaveCAS(
	ctx context.Context,
	expectedGen uint64,
	next RBACCatalogSnapshot,
) (RBACCatalogSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return RBACCatalogSnapshot{}, ctx.Err()
	}
	cp := next.Clone()
	cp.Normalize()
	if err := cp.Validate(); err != nil {
		return RBACCatalogSnapshot{}, err
	}
	if cp.Generation != expectedGen+1 {
		return RBACCatalogSnapshot{}, fmt.Errorf("%w: expected next generation %d, got %d",
			ErrRBACCASConflict, expectedGen+1, cp.Generation)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snap.Generation != expectedGen {
		return s.snap.Clone(), ErrRBACCASConflict
	}
	s.snap = cp
	published := cp.Clone()
	s.snapPtr.Store(&published)
	return s.snap.Clone(), nil
}

// FileRBACStore is a crash-safe, cross-process durable RBACStore backed by a
// SHA-256-checksummed JSON file, exclusive advisory lock, and atomic
// temp-file + fsync + rename + directory-fsync writes.
type FileRBACStore struct {
	dataPath string
	lockPath string
	dir      string
}

// NewFileRBACStore opens or prepares a durable CAS RBAC store at path.
func NewFileRBACStore(path string) (*FileRBACStore, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: empty RBAC store file path", ErrInvalidRBACConfig)
	}
	clean := filepath.Clean(path)
	dir := filepath.Dir(clean)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("vibedb: create RBAC store dir %q: %w", dir, err)
	}
	return &FileRBACStore{
		dataPath: clean,
		lockPath: clean + ".lock",
		dir:      dir,
	}, nil
}

var fileRBACPathLocks sync.Map // lockPath string -> *sync.Mutex

func fileRBACProcessMutex(lockPath string) *sync.Mutex {
	if v, ok := fileRBACPathLocks.Load(lockPath); ok {
		return v.(*sync.Mutex)
	}
	mu := new(sync.Mutex)
	actual, _ := fileRBACPathLocks.LoadOrStore(lockPath, mu)
	return actual.(*sync.Mutex)
}

func (s *FileRBACStore) withLock(ctx context.Context, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Serialize multiple in-process FileRBACStore handles referencing the same
	// path cleanly before acquiring the cross-process advisory file lock.
	pathMu := fileRBACProcessMutex(s.lockPath)
	pathMu.Lock()
	defer pathMu.Unlock()

	lf, err := os.OpenFile(s.lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("vibedb: open RBAC store lock %q: %w", s.lockPath, err)
	}
	defer lf.Close()
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		deadline = time.Now().Add(10 * time.Second)
	}
	if err := storeio.LockWriterUntil(lf, ctx, deadline); err != nil {
		return fmt.Errorf("vibedb: lock RBAC store %q: %w", s.lockPath, err)
	}
	defer func() { _ = storeio.UnlockWriter(lf) }()
	return fn()
}

func (s *FileRBACStore) readLocked() (RBACCatalogSnapshot, error) {
	raw, err := os.ReadFile(s.dataPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return RBACCatalogSnapshot{}, nil
		}
		return RBACCatalogSnapshot{}, err
	}
	return DecodeCheckedRBACSnapshot(raw)
}

func (s *FileRBACStore) writeLocked(snap RBACCatalogSnapshot) error {
	frame, err := EncodeCheckedRBACSnapshot(snap)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(s.dir, ".rbac-catalog-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(frame); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := pageio.DataSync(tmp); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.dataPath); err != nil {
		return err
	}
	cleanup = false
	return syncDirectory(s.dir)
}

// Load implements RBACStore.
func (s *FileRBACStore) Load(ctx context.Context) (RBACCatalogSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return RBACCatalogSnapshot{}, ctx.Err()
	}
	var snap RBACCatalogSnapshot
	err := s.withLock(ctx, func() error {
		var rerr error
		snap, rerr = s.readLocked()
		return rerr
	})
	return snap, err
}

// Generation implements RBACStore.
func (s *FileRBACStore) Generation(ctx context.Context) (uint64, error) {
	snap, err := s.Load(ctx)
	if err != nil {
		return 0, err
	}
	return snap.Generation, nil
}

// SaveCAS implements RBACStore.
func (s *FileRBACStore) SaveCAS(
	ctx context.Context,
	expectedGen uint64,
	next RBACCatalogSnapshot,
) (RBACCatalogSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return RBACCatalogSnapshot{}, ctx.Err()
	}
	cp := next.Clone()
	cp.Normalize()
	if err := cp.Validate(); err != nil {
		return RBACCatalogSnapshot{}, err
	}
	if cp.Generation != expectedGen+1 {
		return RBACCatalogSnapshot{}, fmt.Errorf("%w: expected next generation %d, got %d",
			ErrRBACCASConflict, expectedGen+1, cp.Generation)
	}
	var (
		observed RBACCatalogSnapshot
		conflict bool
	)
	err := s.withLock(ctx, func() error {
		cur, rerr := s.readLocked()
		if rerr != nil {
			return rerr
		}
		if cur.Generation != expectedGen {
			observed = cur
			conflict = true
			return nil
		}
		if werr := s.writeLocked(cp); werr != nil {
			return werr
		}
		observed = cp.Clone()
		return nil
	})
	if err != nil {
		return RBACCatalogSnapshot{}, err
	}
	if conflict {
		return observed, ErrRBACCASConflict
	}
	return observed, nil
}
