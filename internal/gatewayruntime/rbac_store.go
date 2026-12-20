package gatewayruntime

import (
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// RBACStore is the durable CAS persistence interface for the SQL RBAC
// catalog of a gateway without a replicated catalog. A cluster gateway keeps
// roles in the replicated catalog instead.
type RBACStore = sqldriver.RBACStore

// FileRBACStore is a crash-safe, advisory-locked, SHA-256-checksummed file RBACStore.
type FileRBACStore = sqldriver.FileRBACStore

// NewFileRBACStore opens or prepares a crash-safe file-backed CAS RBACStore at path.
func NewFileRBACStore(path string) (*FileRBACStore, error) {
	return sqldriver.NewFileRBACStore(path)
}
