package driver

import (
	"github.com/thesyncim/vibedb-ext/rbac"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// RBACObjectValidator checks object existence during GRANT / REVOKE.
type RBACObjectValidator = rbac.RBACObjectValidator

// ApplyCreateRole applies CREATE ROLE / CREATE USER to a copy of cur.
func ApplyCreateRole(cur RBACCatalogSnapshot, s *sqlast.CreateRoleStmt) (RBACCatalogSnapshot, bool, error) {
	return rbac.ApplyCreateRole(cur, s)
}

// ApplyAlterRole applies ALTER ROLE / ALTER USER to a copy of cur.
func ApplyAlterRole(cur RBACCatalogSnapshot, s *sqlast.AlterRoleStmt) (RBACCatalogSnapshot, bool, error) {
	return rbac.ApplyAlterRole(cur, s)
}

// ApplyDropRole applies DROP ROLE / DROP USER to a copy of cur.
func ApplyDropRole(cur RBACCatalogSnapshot, s *sqlast.DropRoleStmt, activeRole string) (RBACCatalogSnapshot, bool, error) {
	return rbac.ApplyDropRole(cur, s, activeRole)
}

// ApplyGrant applies either role membership GRANT or object privilege GRANT to cur.
func ApplyGrant(cur RBACCatalogSnapshot, s *sqlast.GrantStmt, v RBACObjectValidator) (RBACCatalogSnapshot, bool, error) {
	return rbac.ApplyGrant(cur, s, v)
}

// ApplyRevoke applies either role membership REVOKE or object privilege REVOKE to cur.
func ApplyRevoke(cur RBACCatalogSnapshot, s *sqlast.RevokeStmt, v RBACObjectValidator) (RBACCatalogSnapshot, bool, error) {
	return rbac.ApplyRevoke(cur, s, v)
}

// ApplyRemoveObjectGrants strips all grants referencing (kind, name).
func ApplyRemoveObjectGrants(cur RBACCatalogSnapshot, kind RBACObjectKind, name string) (RBACCatalogSnapshot, bool) {
	return rbac.ApplyRemoveObjectGrants(cur, kind, name)
}

// ApplyRenameObjectGrants migrates grants on (kind, oldName) to (kind, newName).
func ApplyRenameObjectGrants(cur RBACCatalogSnapshot, kind RBACObjectKind, oldName, newName string) (RBACCatalogSnapshot, bool) {
	return rbac.ApplyRenameObjectGrants(cur, kind, oldName, newName)
}
