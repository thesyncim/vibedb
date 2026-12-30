package driver

import (
	"github.com/thesyncim/vibedb-ext/rbac"
)

const (
	scramDefaultIterations = rbac.SCRAMDefaultIterations
	scramMinSaltBytes      = rbac.SCRAMMinSaltBytes
	maxRBACSnapshotBytes   = rbac.MaxRBACSnapshotBytes
)

var (
	// ErrRBACCASConflict reports a SaveCAS generation mismatch. Callers should
	// reload the latest RBACCatalogSnapshot and retry their mutation.
	ErrRBACCASConflict = rbac.ErrRBACCASConflict
	// ErrCorruptRBACState reports a persisted RBAC snapshot that failed
	// checksum, JSON, or invariant validation.
	ErrCorruptRBACState = rbac.ErrCorruptRBACState
	// ErrInvalidRBACConfig reports an invalid RBAC store configuration.
	ErrInvalidRBACConfig = rbac.ErrInvalidRBACConfig
)

// RBACStore provides linearizable CAS-versioned persistence for
// RBACCatalogSnapshot across restarts and across multiple cluster gateways.
type RBACStore = rbac.RBACStore

// MemoryRBACStore is a thread-safe in-memory CAS RBACStore for unit tests and
// ephemeral clusters.
type MemoryRBACStore = rbac.MemoryRBACStore

// NewMemoryRBACStore constructs an empty Generation-0 MemoryRBACStore.
func NewMemoryRBACStore() *MemoryRBACStore {
	return rbac.NewMemoryRBACStore()
}

// FileRBACStore is a crash-safe, cross-process durable RBACStore.
type FileRBACStore = rbac.FileRBACStore

// NewFileRBACStore opens or prepares a durable CAS RBAC store at path.
func NewFileRBACStore(path string) (*FileRBACStore, error) {
	return rbac.NewFileRBACStore(path)
}
