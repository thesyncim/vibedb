package driver

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// RBACObjectValidator checks object existence during GRANT / REVOKE.
type RBACObjectValidator struct {
	RelationExists func(name string) bool
	SequenceExists func(name string) bool
	SchemaExists   func(name string) bool
	DatabaseExists func(name string) bool
}

// ApplyCreateRole applies CREATE ROLE / CREATE USER to a copy of cur.
func ApplyCreateRole(cur RBACCatalogSnapshot, s *sqlast.CreateRoleStmt) (RBACCatalogSnapshot, bool, error) {
	if s == nil {
		return cur, false, errors.New("vibedb: internal CREATE ROLE statement is nil")
	}
	if sota5EqFoldASCII(s.Name, sqlast.PublicRole) {
		return cur, false, errors.New("vibedb: role name cannot be PUBLIC")
	}
	next := cur.Clone()
	for i := range next.Roles {
		if next.Roles[i].Name == s.Name {
			if s.IfNotExists {
				return cur, false, nil
			}
			return cur, false, fmt.Errorf("%w: %q", ErrRoleExists, s.Name)
		}
	}
	if err := checkCatalogRoleCount(len(next.Roles) + 1); err != nil {
		return cur, false, err
	}
	var inRoles []string
	if len(s.InRoles) != 0 {
		var existing bytemap.Set
		existing.Reserve(len(next.Roles))
		for i := range next.Roles {
			existing.AddString(next.Roles[i].Name)
		}
		var seen bytemap.Set
		seen.Reserve(len(s.InRoles))
		inRoles = make([]string, 0, len(s.InRoles))
		for _, parent := range s.InRoles {
			if parent == s.Name {
				return cur, false, fmt.Errorf("%w: role %q cannot be a member of itself", ErrRoleCycle, s.Name)
			}
			if !existing.HasString(parent) {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, parent)
			}
			if seen.AddString(parent) {
				inRoles = append(inRoles, strings.Clone(parent))
			}
		}
		slices.Sort(inRoles)
	}
	var passwordHash string
	if s.HasPassword && !s.PasswordNull {
		var err error
		passwordHash, err = NormalizeSCRAMPassword(s.Password)
		if err != nil {
			return cur, false, err
		}
	}
	var validUntil *time.Time
	if s.HasValidUntil {
		var err error
		validUntil, err = ParseValidUntil(s.ValidUntil)
		if err != nil {
			return cur, false, err
		}
	}
	inherit := true
	if s.HasInherit {
		inherit = s.Inherit
	}
	connLimit := int32(-1)
	if s.HasConnLimit {
		connLimit = s.ConnLimit
	}
	next.Roles = append(next.Roles, RBACRole{
		Name:         strings.Clone(s.Name),
		Superuser:    s.Superuser,
		CreateDB:     s.CreateDB,
		CreateRole:   s.CreateRole,
		CanLogin:     s.Login,
		Inherit:      inherit,
		BypassRLS:    s.BypassRLS,
		Replication:  s.Replication,
		ConnLimit:    connLimit,
		PasswordHash: passwordHash,
		MemberOf:     inRoles,
		ValidUntil:   validUntil,
	})
	next.Generation = cur.Generation + 1
	next.Normalize()
	if err := next.Validate(); err != nil {
		return cur, false, err
	}
	return next, true, nil
}

// ApplyAlterRole applies ALTER ROLE / ALTER USER to a copy of cur.
func ApplyAlterRole(cur RBACCatalogSnapshot, s *sqlast.AlterRoleStmt) (RBACCatalogSnapshot, bool, error) {
	if s == nil {
		return cur, false, errors.New("vibedb: internal ALTER ROLE statement is nil")
	}
	next := cur.Clone()
	idx := -1
	for i := range next.Roles {
		if next.Roles[i].Name == s.Name {
			idx = i
			break
		}
	}
	if idx < 0 {
		return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, s.Name)
	}
	r := &next.Roles[idx]
	if s.HasSuperuser {
		r.Superuser = s.Superuser
	}
	if s.HasLogin {
		r.CanLogin = s.Login
	}
	if s.HasCreateDB {
		r.CreateDB = s.CreateDB
	}
	if s.HasCreateRole {
		r.CreateRole = s.CreateRole
	}
	if s.HasInherit {
		r.Inherit = s.Inherit
	}
	if s.HasBypassRLS {
		r.BypassRLS = s.BypassRLS
	}
	if s.HasReplication {
		r.Replication = s.Replication
	}
	if s.HasConnLimit {
		r.ConnLimit = s.ConnLimit
	}
	if s.HasPassword {
		if s.PasswordNull {
			r.PasswordHash = ""
		} else {
			hash, err := NormalizeSCRAMPassword(s.Password)
			if err != nil {
				return cur, false, err
			}
			r.PasswordHash = hash
		}
	}
	if s.HasValidUntil {
		if s.ValidUntilNull {
			r.ValidUntil = nil
		} else {
			ts, err := ParseValidUntil(s.ValidUntil)
			if err != nil {
				return cur, false, err
			}
			r.ValidUntil = ts
		}
	}
	next.Generation = cur.Generation + 1
	next.Normalize()
	if err := next.Validate(); err != nil {
		return cur, false, err
	}
	return next, true, nil
}

// ApplyDropRole applies DROP ROLE / DROP USER to a copy of cur.
func ApplyDropRole(cur RBACCatalogSnapshot, s *sqlast.DropRoleStmt, activeRole string) (RBACCatalogSnapshot, bool, error) {
	if s == nil {
		return cur, false, errors.New("vibedb: internal DROP ROLE statement is nil")
	}
	if activeRole != "" && activeRole == s.Name {
		return cur, false, &PermissionDeniedError{
			Detail: fmt.Sprintf("current active role %q cannot be dropped", s.Name),
		}
	}
	next := cur.Clone()
	idx := -1
	for i := range next.Roles {
		if next.Roles[i].Name == s.Name {
			idx = i
			break
		}
	}
	if idx < 0 {
		if s.IfExists {
			return cur, false, nil
		}
		return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, s.Name)
	}
	for _, g := range next.Grants {
		if g.Grantee == s.Name && g.Privileges != 0 {
			return cur, false, fmt.Errorf(
				"%w: role %q cannot be dropped because privileges on %q depend on it",
				ErrDependentObjects, s.Name, g.ObjectName,
			)
		}
	}
	for _, dp := range next.DefaultPrivileges {
		if dp.Grantee == s.Name || dp.OwnerRole == s.Name {
			return cur, false, fmt.Errorf(
				"%w: role %q cannot be dropped because default privileges depend on it",
				ErrDependentObjects, s.Name,
			)
		}
	}
	next.Roles = slices.Delete(next.Roles, idx, idx+1)
	next.Settings.DropRole(s.Name)
	for i := range next.Roles {
		if mi := slices.Index(next.Roles[i].MemberOf, s.Name); mi >= 0 {
			next.Roles[i].MemberOf = slices.Delete(next.Roles[i].MemberOf, mi, mi+1)
		}
	}
	next.Generation = cur.Generation + 1
	next.Normalize()
	if err := next.Validate(); err != nil {
		return cur, false, err
	}
	return next, true, nil
}

// ApplyGrant applies either role membership GRANT or object privilege GRANT to cur.
func ApplyGrant(cur RBACCatalogSnapshot, s *sqlast.GrantStmt, v RBACObjectValidator) (RBACCatalogSnapshot, bool, error) {
	if s == nil {
		return cur, false, errors.New("vibedb: internal GRANT statement is nil")
	}
	next := cur.Clone()
	roleMap := bytemap.NewTable[*RBACRole](len(next.Roles))
	for i := range next.Roles {
		roleMap.Put(byteview.Bytes(next.Roles[i].Name), &next.Roles[i])
	}

	if s.IsRoleGrant {
		for _, parent := range s.Roles {
			if !roleMap.Has(byteview.Bytes(parent)) {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, parent)
			}
		}
		for _, grantee := range s.Grantees {
			if !roleMap.Has(byteview.Bytes(grantee)) {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
			}
		}
		visited := bytemap.NewSet(len(next.Roles))
		var stack []string
		for _, parent := range s.Roles {
			for _, grantee := range s.Grantees {
				if parent == grantee {
					return cur, false, fmt.Errorf("%w: role %q cannot be a member of itself", ErrRoleCycle, grantee)
				}
				visited.Reset()
				if rbacRoleHasAncestor(roleMap, visited, &stack, parent, grantee) {
					return cur, false, fmt.Errorf("%w: role %q is already a member of %q", ErrRoleCycle, parent, grantee)
				}
			}
		}
		changed := false
		for _, grantee := range s.Grantees {
			r, _ := roleMap.Get(byteview.Bytes(grantee))
			for _, parent := range s.Roles {
				if !slices.Contains(r.MemberOf, parent) {
					r.MemberOf = append(r.MemberOf, strings.Clone(parent))
					changed = true
				}
			}
		}
		if !changed {
			return cur, false, nil
		}
		for _, grantee := range s.Grantees {
			visited.Reset()
			if rbacRoleHasAncestor(roleMap, visited, &stack, grantee, grantee) {
				return cur, false, fmt.Errorf("%w: role membership cycle detected for %q", ErrRoleCycle, grantee)
			}
		}
		next.Generation = cur.Generation + 1
		next.Normalize()
		if err := next.Validate(); err != nil {
			return cur, false, err
		}
		return next, true, nil
	}

	objKind := RBACObjectKindFromAST(s.ObjectType)
	for _, obj := range s.Objects {
		if err := validateRBACTargetObject(objKind, obj, v); err != nil {
			return cur, false, err
		}
	}
	for _, grantee := range s.Grantees {
		if grantee != sqlast.PublicRole {
			if !roleMap.Has(byteview.Bytes(grantee)) {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
			}
		}
	}
	addMask := uint8(s.Privileges)
	changed := false
	for _, grantee := range s.Grantees {
		for _, obj := range s.Objects {
			found := false
			for i := range next.Grants {
				g := &next.Grants[i]
				if g.Grantee == grantee && g.ObjectKind == objKind && g.ObjectName == obj {
					found = true
					updated := g.Privileges | addMask
					if updated != g.Privileges {
						g.Privileges = updated
						changed = true
					}
					break
				}
			}
			if !found && addMask != 0 {
				next.Grants = append(next.Grants, RBACGrant{
					Grantee:    strings.Clone(grantee),
					ObjectKind: objKind,
					ObjectName: strings.Clone(obj),
					Privileges: addMask,
				})
				changed = true
			}
		}
	}
	if !changed {
		return cur, false, nil
	}
	next.Generation = cur.Generation + 1
	next.Normalize()
	if err := next.Validate(); err != nil {
		return cur, false, err
	}
	return next, true, nil
}

// ApplyRevoke applies either role membership REVOKE or object privilege REVOKE to cur.
func ApplyRevoke(cur RBACCatalogSnapshot, s *sqlast.RevokeStmt, v RBACObjectValidator) (RBACCatalogSnapshot, bool, error) {
	if s == nil {
		return cur, false, errors.New("vibedb: internal REVOKE statement is nil")
	}
	next := cur.Clone()
	roleMap := bytemap.NewTable[*RBACRole](len(next.Roles))
	for i := range next.Roles {
		roleMap.Put(byteview.Bytes(next.Roles[i].Name), &next.Roles[i])
	}

	if s.IsRoleRevoke {
		for _, parent := range s.Roles {
			if !roleMap.Has(byteview.Bytes(parent)) {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, parent)
			}
		}
		for _, grantee := range s.Grantees {
			if !roleMap.Has(byteview.Bytes(grantee)) {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
			}
		}
		changed := false
		for _, grantee := range s.Grantees {
			r, _ := roleMap.Get(byteview.Bytes(grantee))
			for _, parent := range s.Roles {
				if idx := slices.Index(r.MemberOf, parent); idx >= 0 {
					r.MemberOf = slices.Delete(r.MemberOf, idx, idx+1)
					changed = true
				}
			}
		}
		if !changed {
			return cur, false, nil
		}
		next.Generation = cur.Generation + 1
		next.Normalize()
		if err := next.Validate(); err != nil {
			return cur, false, err
		}
		return next, true, nil
	}

	objKind := RBACObjectKindFromAST(s.ObjectType)
	for _, obj := range s.Objects {
		if err := validateRBACTargetObject(objKind, obj, v); err != nil {
			return cur, false, err
		}
	}
	for _, grantee := range s.Grantees {
		if grantee != sqlast.PublicRole {
			if !roleMap.Has(byteview.Bytes(grantee)) {
				return cur, false, fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
			}
		}
	}
	clearMask := uint8(s.Privileges)
	changed := false
	for _, grantee := range s.Grantees {
		for _, obj := range s.Objects {
			for i := range next.Grants {
				g := &next.Grants[i]
				if g.Grantee == grantee && g.ObjectKind == objKind && g.ObjectName == obj {
					updated := g.Privileges &^ clearMask
					if updated != g.Privileges {
						g.Privileges = updated
						changed = true
					}
					break
				}
			}
		}
	}
	if !changed {
		return cur, false, nil
	}
	next.Generation = cur.Generation + 1
	next.Normalize()
	if err := next.Validate(); err != nil {
		return cur, false, err
	}
	return next, true, nil
}

// ApplyRemoveObjectGrants strips all grants referencing (kind, name) after a
// DROP TABLE / DROP VIEW / DROP MATERIALIZED VIEW / DROP SEQUENCE.
func ApplyRemoveObjectGrants(cur RBACCatalogSnapshot, kind RBACObjectKind, name string) (RBACCatalogSnapshot, bool) {
	if len(cur.Grants) == 0 || name == "" {
		return cur, false
	}
	next := cur.Clone()
	changed := false
	kept := next.Grants[:0]
	for _, g := range next.Grants {
		if g.ObjectKind == kind && g.ObjectName == name {
			changed = true
			continue
		}
		kept = append(kept, g)
	}
	if !changed {
		return cur, false
	}
	next.Grants = kept
	next.Generation = cur.Generation + 1
	next.Normalize()
	return next, true
}

// ApplyRenameObjectGrants migrates grants on (kind, oldName) to (kind, newName)
// after ALTER TABLE ... RENAME TO.
func ApplyRenameObjectGrants(cur RBACCatalogSnapshot, kind RBACObjectKind, oldName, newName string) (RBACCatalogSnapshot, bool) {
	if len(cur.Grants) == 0 || oldName == "" || newName == "" || oldName == newName {
		return cur, false
	}
	next := cur.Clone()
	changed := false
	for i := range next.Grants {
		if next.Grants[i].ObjectKind == kind && next.Grants[i].ObjectName == oldName {
			next.Grants[i].ObjectName = strings.Clone(newName)
			changed = true
		}
	}
	if !changed {
		return cur, false
	}
	next.Generation = cur.Generation + 1
	next.Normalize()
	return next, true
}

func validateRBACTargetObject(kind RBACObjectKind, name string, v RBACObjectValidator) error {
	switch kind {
	case RBACObjectTable:
		if v.RelationExists != nil && !v.RelationExists(name) {
			return fmt.Errorf("%w: %q", ErrTableNotFound, name)
		}
	case RBACObjectSequence:
		if v.SequenceExists != nil && !v.SequenceExists(name) {
			return fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
		}
	case RBACObjectSchema:
		if v.SchemaExists != nil && !v.SchemaExists(name) {
			return fmt.Errorf("vibedb: schema %q does not exist", name)
		}
	case RBACObjectDatabase:
		if v.DatabaseExists != nil && !v.DatabaseExists(name) {
			return fmt.Errorf("vibedb: database %q does not exist", name)
		}
	}
	return nil
}
