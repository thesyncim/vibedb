package gatewayruntime

import (
	"context"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/controllerlease"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const defaultReplicatedRBACKey = "cluster-rbac/catalog"

// RBACStore is the durable CAS persistence interface for the cluster-wide SQL
// RBAC catalog.
type RBACStore = sqldriver.RBACStore

// MemoryRBACStore is an in-memory CAS RBACStore for unit tests and ephemeral clusters.
type MemoryRBACStore = sqldriver.MemoryRBACStore

// FileRBACStore is a crash-safe, advisory-locked, SHA-256-checksummed file RBACStore.
type FileRBACStore = sqldriver.FileRBACStore

// NewMemoryRBACStore constructs an empty in-memory CAS RBACStore.
func NewMemoryRBACStore() *MemoryRBACStore {
	return sqldriver.NewMemoryRBACStore()
}

// NewFileRBACStore opens or prepares a crash-safe file-backed CAS RBACStore at path.
func NewFileRBACStore(path string) (*FileRBACStore, error) {
	return sqldriver.NewFileRBACStore(path)
}

// ReplicatedRBACStore adapts any linearizable controllerlease.ReplicatedCASBackend
// (for example the RF3 control-plane Raft group) into a cluster-wide strongly
// consistent RBACStore with SHA-256 payload integrity verification.
type ReplicatedRBACStore struct {
	backend controllerlease.ReplicatedCASBackend
	key     string
}

// NewReplicatedRBACStore creates an RBACStore backed by backend under key
// (defaulting to "cluster-rbac/catalog").
func NewReplicatedRBACStore(
	backend controllerlease.ReplicatedCASBackend,
	key string,
) (*ReplicatedRBACStore, error) {
	if backend == nil {
		return nil, fmt.Errorf("%w: nil ReplicatedCASBackend", ErrInvalidConfig)
	}
	if strings.TrimSpace(key) == "" {
		key = defaultReplicatedRBACKey
	}
	return &ReplicatedRBACStore{
		backend: backend,
		key:     key,
	}, nil
}

// Load implements sqldriver.RBACStore by reading and validating the replicated
// RBAC catalog record from the consensus CAS backend.
func (s *ReplicatedRBACStore) Load(ctx context.Context) (sqldriver.RBACCatalogSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return sqldriver.RBACCatalogSnapshot{}, ctx.Err()
	}
	raw, found, err := s.backend.Get(ctx, s.key)
	if err != nil {
		return sqldriver.RBACCatalogSnapshot{}, err
	}
	if !found {
		return sqldriver.RBACCatalogSnapshot{}, nil
	}
	return sqldriver.DecodeCheckedRBACSnapshot(raw)
}

// Generation implements sqldriver.RBACStore.
func (s *ReplicatedRBACStore) Generation(ctx context.Context) (uint64, error) {
	snap, err := s.Load(ctx)
	if err != nil {
		return 0, err
	}
	return snap.Generation, nil
}

// SaveCAS implements sqldriver.RBACStore using linearizable byte-CAS against
// the backing controllerlease.ReplicatedCASBackend.
func (s *ReplicatedRBACStore) SaveCAS(
	ctx context.Context,
	expectedGen uint64,
	next sqldriver.RBACCatalogSnapshot,
) (sqldriver.RBACCatalogSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return sqldriver.RBACCatalogSnapshot{}, ctx.Err()
	}
	cp := next.Clone()
	cp.Normalize()
	if err := cp.Validate(); err != nil {
		return sqldriver.RBACCatalogSnapshot{}, err
	}
	if cp.Generation != expectedGen+1 {
		return sqldriver.RBACCatalogSnapshot{}, fmt.Errorf("%w: expected next generation %d, got %d",
			sqldriver.ErrRBACCASConflict, expectedGen+1, cp.Generation)
	}
	nextRaw, err := sqldriver.EncodeCheckedRBACSnapshot(cp)
	if err != nil {
		return sqldriver.RBACCatalogSnapshot{}, err
	}

	if expectedGen == 0 {
		swapped, obsRaw, obsFound, cerr := s.backend.CompareAndSwap(ctx, s.key, nil, false, nextRaw)
		if cerr != nil {
			return sqldriver.RBACCatalogSnapshot{}, cerr
		}
		if swapped {
			return cp.Clone(), nil
		}
		if !obsFound {
			return sqldriver.RBACCatalogSnapshot{}, sqldriver.ErrRBACCASConflict
		}
		obs, derr := sqldriver.DecodeCheckedRBACSnapshot(obsRaw)
		if derr != nil {
			return sqldriver.RBACCatalogSnapshot{}, derr
		}
		return obs, sqldriver.ErrRBACCASConflict
	}

	curRaw, found, err := s.backend.Get(ctx, s.key)
	if err != nil {
		return sqldriver.RBACCatalogSnapshot{}, err
	}
	if !found {
		return sqldriver.RBACCatalogSnapshot{}, sqldriver.ErrRBACCASConflict
	}
	curSnap, err := sqldriver.DecodeCheckedRBACSnapshot(curRaw)
	if err != nil {
		return sqldriver.RBACCatalogSnapshot{}, err
	}
	if curSnap.Generation != expectedGen {
		return curSnap, sqldriver.ErrRBACCASConflict
	}

	swapped, obsRaw, obsFound, err := s.backend.CompareAndSwap(ctx, s.key, curRaw, true, nextRaw)
	if err != nil {
		return sqldriver.RBACCatalogSnapshot{}, err
	}
	if swapped {
		return cp.Clone(), nil
	}
	if !obsFound {
		return sqldriver.RBACCatalogSnapshot{}, sqldriver.ErrRBACCASConflict
	}
	obsSnap, derr := sqldriver.DecodeCheckedRBACSnapshot(obsRaw)
	if derr != nil {
		return sqldriver.RBACCatalogSnapshot{}, derr
	}
	return obsSnap, sqldriver.ErrRBACCASConflict
}
