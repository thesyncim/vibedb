package driver

import (
	"github.com/thesyncim/vibedb-ext/rbac"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// RBACObjectKind identifies the object namespace for an RBACGrant or default
// privilege rule.
type RBACObjectKind = rbac.RBACObjectKind

const (
	RBACObjectTable    = rbac.RBACObjectTable
	RBACObjectSchema   = rbac.RBACObjectSchema
	RBACObjectSequence = rbac.RBACObjectSequence
	RBACObjectDatabase = rbac.RBACObjectDatabase
)

// RBACObjectKindFromAST maps a SQL parser GrantObjectType into RBACObjectKind.
func RBACObjectKindFromAST(t sqlast.GrantObjectType) RBACObjectKind {
	return rbac.RBACObjectKindFromAST(t)
}

// RBACRole is the canonical durable definition of one SQL role.
type RBACRole = rbac.RBACRole

// RBACGrant records a granted privilege bitmask for one grantee on one object.
type RBACGrant = rbac.RBACGrant

// RBACDefaultPrivilege records a default privilege entry applied to future
// objects created in Schema by OwnerRole.
type RBACDefaultPrivilege = rbac.RBACDefaultPrivilege

// RBACCatalogSnapshot is the JSON-serializable, CAS-versioned state of the
// cluster-wide SQL RBAC catalog.
type RBACCatalogSnapshot = rbac.RBACCatalogSnapshot

// EncodeCheckedRBACSnapshot canonicalizes, validates, JSON-encodes, and appends
// a trailing SHA-256 checksum to snap.
func EncodeCheckedRBACSnapshot(snap RBACCatalogSnapshot) ([]byte, error) {
	return rbac.EncodeCheckedRBACSnapshot(snap)
}

// DecodeCheckedRBACSnapshot verifies the trailing SHA-256 checksum, decodes
// JSON, and validates all RBAC catalog invariants.
func DecodeCheckedRBACSnapshot(raw []byte) (RBACCatalogSnapshot, error) {
	return rbac.DecodeCheckedRBACSnapshot(raw)
}
