package driver

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibekit/settings"
)

// AlterSettingAuthority answers the privilege questions an ALTER ... SET asks
// about the role running it.
type AlterSettingAuthority struct {
	// Superuser reports whether the running role is a superuser.
	Superuser bool
	// CanAlterRole reports whether the running role may change role's
	// attributes (itself, or a non-superuser role when it has CREATEROLE).
	CanAlterRole func(role string) bool
	// RoleExists and DatabaseExists validate the names the statement uses.
	RoleExists     func(role string) bool
	DatabaseExists func(db string) bool
}

// AlterSettingTarget maps a parsed ALTER ... SET onto its catalog scope.
func AlterSettingTarget(st *sqlast.AlterSettingStmt) settings.Target {
	switch st.Scope {
	case sqlast.AlterSettingSystem:
		return settings.Target{Kind: settings.TargetSystem}
	case sqlast.AlterSettingDatabase:
		return settings.Target{Kind: settings.TargetDBRole, Database: st.Database}
	}
	return settings.Target{Kind: settings.TargetDBRole, Database: st.Database, Role: st.Role}
}

// ApplyAlterSettingCatalog applies ALTER SYSTEM / DATABASE / ROLE ... SET or
// RESET to cat and reports whether it changed.
func ApplyAlterSettingCatalog(cat *settings.Catalog, st *sqlast.AlterSettingStmt, auth AlterSettingAuthority) (bool, error) {
	if st == nil {
		return false, fmt.Errorf("vibedb: internal %s statement is nil", "ALTER ... SET")
	}
	t := AlterSettingTarget(st)
	if t.Database != "" && auth.DatabaseExists != nil && !auth.DatabaseExists(t.Database) {
		return false, &settings.Error{Code: settings.SQLStateUndefinedObject,
			Message: fmt.Sprintf("database %q does not exist", t.Database)}
	}
	// The statement's own privilege comes first; CheckAlter then applies the
	// parameter's context (a superuser-only parameter needs a superuser even
	// for a role the caller may otherwise alter).
	switch {
	case auth.Superuser:
	case t.Kind == settings.TargetSystem:
		return false, &settings.Error{Code: settings.SQLStateInsufficientPrivilege,
			Message: "permission denied to perform ALTER SYSTEM", Hint: "Only a superuser may run ALTER SYSTEM."}
	case t.Role == "":
		return false, &settings.Error{Code: settings.SQLStateInsufficientPrivilege,
			Message: fmt.Sprintf("permission denied to run %s", t.Statement()),
			Hint:    "Only a superuser may set defaults for every role or for a database."}
	case auth.CanAlterRole == nil || !auth.CanAlterRole(t.Role):
		return false, &settings.Error{Code: settings.SQLStateInsufficientPrivilege,
			Message: fmt.Sprintf("permission denied to alter role %q", t.Role)}
	}
	if t.Role != "" && auth.RoleExists != nil && !auth.RoleExists(t.Role) {
		return false, &settings.Error{Code: settings.SQLStateUndefinedObject,
			Message: fmt.Sprintf("role %q does not exist", t.Role)}
	}
	if st.ResetAll {
		return cat.Reset(t, ""), nil
	}
	name, value, err := settings.CheckAlter(t, st.Name, st.Value, st.Reset, auth.Superuser)
	if err != nil {
		return false, err
	}
	if st.Reset {
		return cat.Reset(t, name), nil
	}
	return cat.Set(t, name, value), nil
}

// ApplyAlterSetting applies an ALTER ... SET to the RBAC catalog snapshot run
// by activeRole ("" is the built-in administrator).
func ApplyAlterSetting(cur RBACCatalogSnapshot, st *sqlast.AlterSettingStmt, activeRole string, databaseExists func(string) bool) (RBACCatalogSnapshot, bool, error) {
	compiled := CompileRBAC(cur)
	auth := AlterSettingAuthority{
		Superuser: compiled.IsSuperuser(activeRole),
		CanAlterRole: func(role string) bool {
			if role == activeRole {
				return true
			}
			target, ok := compiled.Role(role)
			return compiled.CheckRoleAdmin(activeRole, ok && target.Superuser, "ALTER ROLE") == nil
		},
		RoleExists: func(role string) bool {
			_, ok := compiled.Role(role)
			return ok
		},
		DatabaseExists: databaseExists,
	}
	next := cur.Clone()
	changed, err := ApplyAlterSettingCatalog(&next.Settings, st, auth)
	if err != nil || !changed {
		return cur, false, err
	}
	next.Generation = cur.Generation + 1
	next.Normalize()
	if err := next.Validate(); err != nil {
		return cur, false, err
	}
	return next, true, nil
}

// IsSuperuser reports whether role is the built-in administrator ("") or a
// SUPERUSER role.
func (c *CompiledRBAC) IsSuperuser(role string) bool {
	if c == nil || c.CompiledRBAC == nil {
		return role == ""
	}
	return c.CheckSuperuser(role, "") == nil
}

// SettingDefaults returns the persisted setting defaults that apply to a
// session of role in db, lowest precedence first.
func (c *CompiledRBAC) SettingDefaults(db, role string) []settings.Applied {
	if c == nil || c.settings.Empty() {
		return nil
	}
	return c.settings.Resolve(db, role, nil)
}
