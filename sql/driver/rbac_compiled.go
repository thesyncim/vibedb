package driver

import (
	"github.com/thesyncim/vibedb-ext/rbac"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibekit/settings"
)

// CompileOptions configures optional host callbacks for CompileRBACWithOptions.
type CompileOptions = rbac.CompileOptions

// CompiledRBAC is an immutable, pre-flattened privilege evaluation index built
// from an RBACCatalogSnapshot. Readers evaluate checks lock-free in O(1).
type CompiledRBAC struct {
	*rbac.CompiledRBAC
	settings settings.Catalog
}

// CompileRBAC compiles snap into an immutable CompiledRBAC index configured
// with the driver's virtual pg_catalog table predicate.
func CompileRBAC(snap RBACCatalogSnapshot) *CompiledRBAC {
	return CompileRBACWithOptions(snap, rbac.CompileOptions{
		IsVirtualTable: IsVirtualPGCatalogTable,
	})
}

// CompileRBACWithOptions compiles snap into an immutable CompiledRBAC index
// configured with opts.
func CompileRBACWithOptions(snap RBACCatalogSnapshot, opts CompileOptions) *CompiledRBAC {
	compiled := rbac.CompileRBACWithOptions(snap, opts)
	return &CompiledRBAC{
		CompiledRBAC: compiled,
		settings:     compiled.Snapshot().Settings,
	}
}

// RBACRequirement is one coalesced (relation, privilege bitmask) check
// extracted from a parsed SQL statement.
type RBACRequirement = rbac.RBACRequirement

// StatementRBACPlan summarizes the privilege requirements of a parsed SQL statement.
type StatementRBACPlan = rbac.StatementRBACPlan

// ExtractStatementRBAC computes the RBAC privilege requirements of tree from
// the authored AST (before view expansion so GRANT SELECT ON view works).
func ExtractStatementRBAC(tree *sqlast.Statement) StatementRBACPlan {
	return rbac.ExtractStatementRBACWithVirtualCheck(tree, isVirtualRBACTable)
}
