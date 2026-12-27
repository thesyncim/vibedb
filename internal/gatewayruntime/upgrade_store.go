package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/clusterversion"
	"github.com/thesyncim/vibedb/internal/controllerlease"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	defaultReplicatedUpgradeKey = "cluster-upgrade/state"
	maxUpgradeStateFileBytes    = 4 << 20
)

// ErrCorruptUpgradeState is returned when a persisted upgrade state file or
// replicated record fails checksum or schema validation.
var ErrCorruptUpgradeState = errors.New("gatewayruntime: corrupt upgrade state")

// UpgradeStateStore provides linearizable Read and CAS persistence for
// ClusterUpgradeState across coordinator restarts and multiple frontends.
type UpgradeStateStore interface {
	Read(ctx context.Context) (clusterversion.ClusterUpgradeState, bool, error)
	CompareAndSwap(
		ctx context.Context,
		expectedGeneration uint64,
		next clusterversion.ClusterUpgradeState,
	) (swapped bool, observed clusterversion.ClusterUpgradeState, err error)
}

// checkUpgradeCAS distinguishes a lost race (false, nil) from an invalid
// transition. The caller validates next before reading the current state
// and keeps its store lock or exact byte comparison through the write.
func checkUpgradeCAS(expected uint64, present bool, current, next *clusterversion.ClusterUpgradeState) (bool, error) {
	if expected == 0 {
		if present {
			return false, nil
		}
		if next.Generation != 1 {
			return false, fmt.Errorf("%w: initial generation must be 1", clusterversion.ErrInvalidVersion)
		}
		return true, nil
	}
	if !present || current.Generation != expected {
		return false, nil
	}
	if next.Generation != expected+1 {
		return false, fmt.Errorf("%w: expected next generation %d, got %d",
			clusterversion.ErrUpgradeConflict, expected+1, next.Generation)
	}
	if next.ActiveVersion.Compare(current.ActiveVersion) < 0 {
		return false, fmt.Errorf("%w: store refuses active version downgrade %s -> %s",
			clusterversion.ErrVersionDowngrade, current.ActiveVersion, next.ActiveVersion)
	}
	return true, nil
}

// MemoryUpgradeStateStore is a thread-safe in-memory UpgradeStateStore.
type MemoryUpgradeStateStore struct {
	mu      sync.Mutex
	present bool
	state   clusterversion.ClusterUpgradeState
}

// NewMemoryUpgradeStateStore creates an empty in-memory CAS store.
func NewMemoryUpgradeStateStore() *MemoryUpgradeStateStore {
	return &MemoryUpgradeStateStore{}
}

// Read returns the current persisted state, if any.
func (s *MemoryUpgradeStateStore) Read(ctx context.Context) (clusterversion.ClusterUpgradeState, bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return clusterversion.ClusterUpgradeState{}, false, ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.present {
		return clusterversion.ClusterUpgradeState{}, false, nil
	}
	return s.state.Clone(), true, nil
}

// CompareAndSwap atomically commits next when expectedGeneration matches the
// current persisted generation (0 for initial creation). It enforces monotonic
// Generation and monotonic ActiveVersion.
func (s *MemoryUpgradeStateStore) CompareAndSwap(
	ctx context.Context,
	expectedGeneration uint64,
	next clusterversion.ClusterUpgradeState,
) (bool, clusterversion.ClusterUpgradeState, error) {
	if ctx != nil && ctx.Err() != nil {
		return false, clusterversion.ClusterUpgradeState{}, ctx.Err()
	}
	if err := next.Valid(); err != nil {
		return false, clusterversion.ClusterUpgradeState{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if ok, err := checkUpgradeCAS(expectedGeneration, s.present, &s.state, &next); !ok {
		return false, s.state.Clone(), err
	}
	s.state = next.Clone()
	s.present = true
	return true, next.Clone(), nil
}

// FileUpgradeStateStore is a crash-safe, cross-process durable
// UpgradeStateStore backed by a checksummed file guarded by an exclusive
// advisory lock file and atomic temp-file + fsync + rename writes.
type FileUpgradeStateStore struct {
	dataPath string
	lockPath string
	dir      string
	mu       sync.Mutex
}

// NewFileUpgradeStateStore opens or creates a durable CAS store at path.
func NewFileUpgradeStateStore(path string) (*FileUpgradeStateStore, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("%w: empty upgrade state file path", ErrInvalidConfig)
	}
	clean := filepath.Clean(path)
	dir := filepath.Dir(clean)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("gatewayruntime: create upgrade state dir %q: %w", dir, err)
	}
	return &FileUpgradeStateStore{
		dataPath: clean,
		lockPath: clean + ".lock",
		dir:      dir,
	}, nil
}

func (s *FileUpgradeStateStore) withLock(fn func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	lf, err := os.OpenFile(s.lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("gatewayruntime: open upgrade state lock %q: %w", s.lockPath, err)
	}
	defer lf.Close()
	if err := storeio.LockWriter(lf); err != nil {
		return fmt.Errorf("gatewayruntime: lock upgrade state %q: %w", s.lockPath, err)
	}
	defer func() { _ = storeio.UnlockWriter(lf) }()
	return fn()
}

func encodeCheckedUpgradeState(state clusterversion.ClusterUpgradeState) ([]byte, error) {
	if err := state.Valid(); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(payload)
	frame := make([]byte, len(payload)+len(sum))
	copy(frame, payload)
	copy(frame[len(payload):], sum[:])
	return frame, nil
}

func decodeCheckedUpgradeState(raw []byte) (clusterversion.ClusterUpgradeState, error) {
	if len(raw) <= sha256.Size || len(raw) > maxUpgradeStateFileBytes {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: invalid frame size %d", ErrCorruptUpgradeState, len(raw))
	}
	payload := raw[:len(raw)-sha256.Size]
	trailer := raw[len(raw)-sha256.Size:]
	sum := sha256.Sum256(payload)
	if !bytes.Equal(sum[:], trailer) {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: sha256 checksum mismatch", ErrCorruptUpgradeState)
	}
	var state clusterversion.ClusterUpgradeState
	if err := json.Unmarshal(payload, &state); err != nil {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: json decode: %v", ErrCorruptUpgradeState, err)
	}
	if err := state.Valid(); err != nil {
		return clusterversion.ClusterUpgradeState{}, fmt.Errorf("%w: %v", ErrCorruptUpgradeState, err)
	}
	return state, nil
}

func (s *FileUpgradeStateStore) readLocked() (clusterversion.ClusterUpgradeState, bool, error) {
	raw, err := os.ReadFile(s.dataPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return clusterversion.ClusterUpgradeState{}, false, nil
		}
		return clusterversion.ClusterUpgradeState{}, false, err
	}
	state, err := decodeCheckedUpgradeState(raw)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, false, err
	}
	return state, true, nil
}

func (s *FileUpgradeStateStore) writeLocked(state clusterversion.ClusterUpgradeState) error {
	frame, err := encodeCheckedUpgradeState(state)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(s.dir, ".upgrade-state-*.tmp")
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
	if err := tmp.Sync(); err != nil {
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
	if d, err := os.Open(s.dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// Read returns the persisted state from disk.
func (s *FileUpgradeStateStore) Read(ctx context.Context) (clusterversion.ClusterUpgradeState, bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return clusterversion.ClusterUpgradeState{}, false, ctx.Err()
	}
	var (
		state   clusterversion.ClusterUpgradeState
		present bool
	)
	err := s.withLock(func() error {
		var rerr error
		state, present, rerr = s.readLocked()
		return rerr
	})
	return state, present, err
}

// CompareAndSwap atomically persists next if the file's current generation
// matches expectedGeneration.
func (s *FileUpgradeStateStore) CompareAndSwap(
	ctx context.Context,
	expectedGeneration uint64,
	next clusterversion.ClusterUpgradeState,
) (bool, clusterversion.ClusterUpgradeState, error) {
	if ctx != nil && ctx.Err() != nil {
		return false, clusterversion.ClusterUpgradeState{}, ctx.Err()
	}
	if err := next.Valid(); err != nil {
		return false, clusterversion.ClusterUpgradeState{}, err
	}
	var (
		swapped  bool
		observed clusterversion.ClusterUpgradeState
	)
	err := s.withLock(func() error {
		current, exists, rerr := s.readLocked()
		if rerr != nil {
			return rerr
		}
		if ok, err := checkUpgradeCAS(expectedGeneration, exists, &current, &next); !ok {
			observed = current
			return err
		}
		if err := s.writeLocked(next); err != nil {
			return err
		}
		swapped = true
		observed = next.Clone()
		return nil
	})
	return swapped, observed, err
}

// ReplicatedUpgradeStateStore adapts any linearizable
// controllerlease.ReplicatedCASBackend (for example the cluster control Raft
// group) into an UpgradeStateStore with SHA-256 payload integrity checks.
type ReplicatedUpgradeStateStore struct {
	backend controllerlease.ReplicatedCASBackend
	key     string
}

// NewReplicatedUpgradeStateStore creates an UpgradeStateStore backed by
// backend under key (defaulting to "cluster-upgrade/state").
func NewReplicatedUpgradeStateStore(backend controllerlease.ReplicatedCASBackend, key string) (*ReplicatedUpgradeStateStore, error) {
	if backend == nil {
		return nil, fmt.Errorf("%w: nil ReplicatedCASBackend", ErrInvalidConfig)
	}
	if strings.TrimSpace(key) == "" {
		key = defaultReplicatedUpgradeKey
	}
	return &ReplicatedUpgradeStateStore{backend: backend, key: key}, nil
}

// Read fetches and validates the replicated upgrade state record.
func (s *ReplicatedUpgradeStateStore) Read(ctx context.Context) (clusterversion.ClusterUpgradeState, bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return clusterversion.ClusterUpgradeState{}, false, ctx.Err()
	}
	raw, found, err := s.backend.Get(ctx, s.key)
	if err != nil || !found {
		return clusterversion.ClusterUpgradeState{}, false, err
	}
	state, err := decodeCheckedUpgradeState(raw)
	if err != nil {
		return clusterversion.ClusterUpgradeState{}, false, err
	}
	return state, true, nil
}

// CompareAndSwap atomically updates the replicated upgrade state record.
func (s *ReplicatedUpgradeStateStore) CompareAndSwap(
	ctx context.Context,
	expectedGeneration uint64,
	next clusterversion.ClusterUpgradeState,
) (bool, clusterversion.ClusterUpgradeState, error) {
	if ctx != nil && ctx.Err() != nil {
		return false, clusterversion.ClusterUpgradeState{}, ctx.Err()
	}
	nextRaw, err := encodeCheckedUpgradeState(next)
	if err != nil {
		return false, clusterversion.ClusterUpgradeState{}, err
	}
	// A create compares against absence directly. Updates must compare the
	// exact persisted bytes, even when re-encoding would produce the same state.
	var currentRaw []byte
	var current clusterversion.ClusterUpgradeState
	present := expectedGeneration != 0
	if present {
		var found bool
		currentRaw, found, err = s.backend.Get(ctx, s.key)
		if err != nil || !found {
			return false, clusterversion.ClusterUpgradeState{}, err
		}
		current, err = decodeCheckedUpgradeState(currentRaw)
		if err != nil {
			return false, clusterversion.ClusterUpgradeState{}, err
		}
	}
	if ok, err := checkUpgradeCAS(expectedGeneration, present, &current, &next); !ok {
		return false, current, err
	}
	swapped, observedRaw, found, err := s.backend.CompareAndSwap(ctx, s.key, currentRaw, present, nextRaw)
	if err != nil {
		return false, clusterversion.ClusterUpgradeState{}, err
	}
	if swapped {
		return true, next.Clone(), nil
	}
	if !found {
		return false, clusterversion.ClusterUpgradeState{}, nil
	}
	observed, err := decodeCheckedUpgradeState(observedRaw)
	return false, observed, err
}
