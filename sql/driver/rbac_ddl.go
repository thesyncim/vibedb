package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func (c *conn) execRBACStatement(ctx context.Context, tree *sqlast.Statement) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	switch tree.Kind {
	case sqlast.KindSetRole:
		return result{}, c.execSetRole(tree.SetRole)
	case sqlast.KindResetRole:
		c.activeRole = ""
		return result{}, nil
	}
	if c.tx != nil {
		return nil, ErrDDLInTransaction
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	switch tree.Kind {
	case sqlast.KindCreateRole:
		return result{}, c.execCreateRole(ctx, tree.CreateRole)
	case sqlast.KindAlterRole:
		return result{}, c.execAlterRole(ctx, tree.AlterRole)
	case sqlast.KindDropRole:
		return result{}, c.execDropRole(ctx, tree.DropRole)
	case sqlast.KindGrant:
		return result{}, c.execGrant(ctx, tree.Grant)
	case sqlast.KindRevoke:
		return result{}, c.execRevoke(ctx, tree.Revoke)
	case sqlast.KindAlterSetting:
		return result{}, c.execAlterSetting(ctx, tree.AlterSetting)
	default:
		return nil, fmt.Errorf("vibedb: unsupported RBAC statement %s", tree.Kind)
	}
}

func (c *conn) execSetRole(s *sqlast.SetRoleStmt) error {
	if s == nil {
		return errors.New("vibedb: internal SET ROLE statement is nil")
	}
	if s.None {
		c.activeRole = ""
		return nil
	}
	target := s.Role
	snap := c.db.rbac.Load()
	if snap == nil {
		return fmt.Errorf("%w: %q", ErrRoleNotFound, target)
	}
	if _, exists := snap.lookupRole(target); !exists {
		return fmt.Errorf("%w: %q", ErrRoleNotFound, target)
	}
	// Default embedded superuser (activeRole == "") or any SUPERUSER role can
	// SET ROLE to any existing role. Non-superuser roles can only SET ROLE to
	// themselves or a role they are (transitively) a member of.
	if c.activeRole != "" && c.activeRole != target {
		curEntry, ok := snap.lookupRole(c.activeRole)
		if !ok {
			return &PermissionDeniedError{
				Detail: fmt.Sprintf("active role %q no longer exists", c.activeRole),
			}
		}
		if !curEntry.superuser && !curEntry.isMemberOf(target) {
			return &PermissionDeniedError{
				Detail: fmt.Sprintf("role %q is not a member of role %q", c.activeRole, target),
			}
		}
	}
	c.activeRole = target
	return nil
}

func (c *conn) execCreateRole(ctx context.Context, s *sqlast.CreateRoleStmt) error {
	if s == nil {
		return errors.New("vibedb: internal CREATE ROLE statement is nil")
	}
	if strings.EqualFold(s.Name, sqlast.PublicRole) {
		return errors.New("vibedb: role name cannot be PUBLIC")
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.Unlock()

	if c.db.closed {
		return sqldriver.ErrBadConn
	}
	if _, exists := c.db.catalog.Roles.find(s.Name); exists {
		if s.IfNotExists {
			return nil
		}
		return fmt.Errorf("%w: %q", ErrRoleExists, s.Name)
	}
	if err := checkCatalogRoleCount(c.db.catalog.Roles.len() + 1); err != nil {
		return err
	}
	var inRoles []string
	if len(s.InRoles) != 0 {
		var seen bytemap.Set
		seen.Reserve(len(s.InRoles))
		inRoles = make([]string, 0, len(s.InRoles))
		for _, parent := range s.InRoles {
			if parent == s.Name {
				return fmt.Errorf("%w: role %q cannot be a member of itself", ErrRoleCycle, s.Name)
			}
			if _, ok := c.db.catalog.Roles.find(parent); !ok {
				return fmt.Errorf("%w: %q", ErrRoleNotFound, parent)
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
			return err
		}
	}
	var validUntil string
	if s.HasValidUntil {
		ts, err := ParseValidUntil(s.ValidUntil)
		if err != nil {
			return err
		}
		if ts != nil {
			validUntil = ts.UTC().Format(time.RFC3339)
		}
	}
	if c.db.catalog.Roles == nil {
		c.db.catalog.Roles = newNameTable[*roleMeta](0)
	}
	roleName := strings.Clone(s.Name)
	connLimit := int32(-1)
	if s.HasConnLimit {
		connLimit = s.ConnLimit
	}
	c.db.catalog.Roles.set(roleName, &roleMeta{
		Superuser:    s.Superuser,
		Login:        s.Login,
		CreateDB:     s.CreateDB,
		CreateRole:   s.CreateRole,
		NoInherit:    s.HasInherit && !s.Inherit,
		BypassRLS:    s.BypassRLS,
		Replication:  s.Replication,
		HasConnLimit: true,
		ConnLimit:    connLimit,
		PasswordHash: passwordHash,
		ValidUntil:   validUntil,
		InRoles:      inRoles,
	})
	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			c.db.catalog.Roles.remove(roleName)
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (c *conn) execAlterRole(ctx context.Context, s *sqlast.AlterRoleStmt) error {
	if s == nil {
		return errors.New("vibedb: internal ALTER ROLE statement is nil")
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.Unlock()

	if c.db.closed {
		return sqldriver.ErrBadConn
	}
	meta, exists := c.db.catalog.Roles.find(s.Name)
	if !exists || meta == nil {
		return fmt.Errorf("%w: %q", ErrRoleNotFound, s.Name)
	}
	prev := *meta
	if s.HasSuperuser {
		meta.Superuser = s.Superuser
	}
	if s.HasLogin {
		meta.Login = s.Login
	}
	if s.HasCreateDB {
		meta.CreateDB = s.CreateDB
	}
	if s.HasCreateRole {
		meta.CreateRole = s.CreateRole
	}
	if s.HasInherit {
		meta.NoInherit = !s.Inherit
	}
	if s.HasBypassRLS {
		meta.BypassRLS = s.BypassRLS
	}
	if s.HasReplication {
		meta.Replication = s.Replication
	}
	if s.HasConnLimit {
		meta.HasConnLimit = true
		meta.ConnLimit = s.ConnLimit
	}
	if s.HasPassword {
		if s.PasswordNull {
			meta.PasswordHash = ""
		} else {
			hash, err := NormalizeSCRAMPassword(s.Password)
			if err != nil {
				*meta = prev
				return err
			}
			meta.PasswordHash = hash
		}
	}
	if s.HasValidUntil {
		if s.ValidUntilNull {
			meta.ValidUntil = ""
		} else {
			ts, err := ParseValidUntil(s.ValidUntil)
			if err != nil {
				*meta = prev
				return err
			}
			if ts == nil {
				meta.ValidUntil = ""
			} else {
				meta.ValidUntil = ts.UTC().Format(time.RFC3339)
			}
		}
	}
	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			*meta = prev
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (c *conn) execDropRole(ctx context.Context, s *sqlast.DropRoleStmt) error {
	if s == nil {
		return errors.New("vibedb: internal DROP ROLE statement is nil")
	}
	if c.activeRole == s.Name {
		return &PermissionDeniedError{
			Detail: fmt.Sprintf("current active role %q cannot be dropped", s.Name),
		}
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.Unlock()

	if c.db.closed {
		return sqldriver.ErrBadConn
	}
	oldMeta, exists := c.db.catalog.Roles.find(s.Name)
	if !exists {
		if s.IfExists {
			return nil
		}
		return fmt.Errorf("%w: %q", ErrRoleNotFound, s.Name)
	}
	// Refuse DROP ROLE if the role still holds object privileges (matching PostgreSQL).
	if roleGrants := c.db.catalog.Grants.get(s.Name); roleGrants.len() != 0 {
		for tbl, mask := range roleGrants.all {
			if mask != 0 {
				return fmt.Errorf(
					"%w: role %q cannot be dropped because privileges on %q depend on it",
					ErrDependentObjects, s.Name, tbl,
				)
			}
		}
	}
	// Clean up membership references in other roles (matching PostgreSQL).
	type savedMembership struct {
		role    string
		inRoles []string
	}
	var modified []savedMembership
	for otherName, otherMeta := range c.db.catalog.Roles.all {
		if otherName == s.Name || otherMeta == nil || len(otherMeta.InRoles) == 0 {
			continue
		}
		idx := slices.Index(otherMeta.InRoles, s.Name)
		if idx < 0 {
			continue
		}
		modified = append(modified, savedMembership{
			role:    otherName,
			inRoles: slices.Clone(otherMeta.InRoles),
		})
		otherMeta.InRoles = slices.Delete(otherMeta.InRoles, idx, idx+1)
	}
	c.db.catalog.Roles.remove(s.Name)
	c.db.catalog.Grants.remove(s.Name)
	oldSettings := c.db.catalog.Settings.Clone()
	c.db.catalog.Settings.DropRole(s.Name)

	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			c.db.catalog.Settings = oldSettings
			c.db.catalog.Roles.set(s.Name, oldMeta)
			for _, m := range modified {
				c.db.catalog.Roles.get(m.role).InRoles = m.inRoles
			}
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (c *conn) execGrant(ctx context.Context, s *sqlast.GrantStmt) error {
	if s == nil {
		return errors.New("vibedb: internal GRANT statement is nil")
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.Unlock()

	if c.db.closed {
		return sqldriver.ErrBadConn
	}
	if s.IsRoleGrant {
		return c.execGrantRolesLocked(s)
	}
	return c.execGrantPrivilegesLocked(s)
}

type savedRoleInRoles struct {
	role string
	prev []string
}

func (d *database) validateRoleMembershipArgsLocked(parents, grantees []string) error {
	for _, parent := range parents {
		if _, ok := d.catalog.Roles.find(parent); !ok {
			return fmt.Errorf("%w: %q", ErrRoleNotFound, parent)
		}
	}
	for _, grantee := range grantees {
		if _, ok := d.catalog.Roles.find(grantee); !ok {
			return fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
		}
	}
	return nil
}

func (d *database) restoreRoleInRolesLocked(saved []savedRoleInRoles) {
	for _, orig := range saved {
		d.catalog.Roles.get(orig.role).InRoles = orig.prev
	}
}

func (d *database) validatePrivilegeTargetsLocked(objects, grantees []string) error {
	for _, obj := range objects {
		if !d.relationExistsLocked(obj) {
			return fmt.Errorf("%w: %q", ErrTableNotFound, obj)
		}
	}
	for _, grantee := range grantees {
		if grantee != sqlast.PublicRole {
			if _, ok := d.catalog.Roles.find(grantee); !ok {
				return fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
			}
		}
	}
	return nil
}

func (c *conn) execGrantRolesLocked(s *sqlast.GrantStmt) error {
	if err := c.db.validateRoleMembershipArgsLocked(s.Roles, s.Grantees); err != nil {
		return err
	}
	// Check cycles before mutating.
	// GRANT parent TO grantee adds edge grantee -> parent.
	// This forms a cycle iff parent == grantee OR parent already has ancestor grantee.
	for _, parent := range s.Roles {
		for _, grantee := range s.Grantees {
			if parent == grantee {
				return fmt.Errorf("%w: role %q cannot be a member of itself", ErrRoleCycle, grantee)
			}
			if roleHasAncestor(c.db.catalog.Roles, parent, grantee) {
				return fmt.Errorf("%w: role %q is already a member of %q", ErrRoleCycle, parent, grantee)
			}
		}
	}
	saved := make([]savedRoleInRoles, 0, len(s.Grantees))
	var savedSeen bytemap.Set
	savedSeen.Reserve(len(s.Grantees))
	changed := false
	for _, grantee := range s.Grantees {
		meta := c.db.catalog.Roles.get(grantee)
		if savedSeen.AddString(grantee) {
			saved = append(saved, savedRoleInRoles{role: grantee, prev: slices.Clone(meta.InRoles)})
		}
		for _, parent := range s.Roles {
			if !slices.Contains(meta.InRoles, parent) {
				meta.InRoles = append(meta.InRoles, strings.Clone(parent))
				changed = true
			}
		}
		slices.Sort(meta.InRoles)
	}
	if !changed {
		return nil
	}
	// Verify no multi-edge cycle was introduced within a single multi-role GRANT statement.
	for _, grantee := range s.Grantees {
		if roleHasAncestor(c.db.catalog.Roles, grantee, grantee) {
			c.db.restoreRoleInRolesLocked(saved)
			return fmt.Errorf("%w: role membership cycle detected for %q", ErrRoleCycle, grantee)
		}
	}
	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			c.db.restoreRoleInRolesLocked(saved)
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (c *conn) execGrantPrivilegesLocked(s *sqlast.GrantStmt) error {
	if err := c.db.validatePrivilegeTargetsLocked(s.Objects, s.Grantees); err != nil {
		return err
	}
	savedGrants := cloneCatalogGrants(c.db.catalog.Grants)
	if c.db.catalog.Grants == nil {
		c.db.catalog.Grants = newNameTable[*nameTable[uint8]](0)
	}
	changed := false
	addMask := uint8(s.Privileges)
	for _, grantee := range s.Grantees {
		gKey := strings.Clone(grantee)
		tablePrivs := c.db.catalog.Grants.get(gKey)
		if tablePrivs == nil {
			tablePrivs = newNameTable[uint8](0)
			c.db.catalog.Grants.set(gKey, tablePrivs)
		}
		for _, obj := range s.Objects {
			oKey := strings.Clone(obj)
			prev := tablePrivs.get(oKey)
			next := prev | addMask
			if next != prev {
				tablePrivs.set(oKey, next)
				changed = true
			}
		}
	}
	if !changed {
		return nil
	}
	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			c.db.catalog.Grants = savedGrants
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (c *conn) execRevoke(ctx context.Context, s *sqlast.RevokeStmt) error {
	if s == nil {
		return errors.New("vibedb: internal REVOKE statement is nil")
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.Unlock()

	if c.db.closed {
		return sqldriver.ErrBadConn
	}
	if s.IsRoleRevoke {
		return c.execRevokeRolesLocked(s)
	}
	return c.execRevokePrivilegesLocked(s)
}

func (c *conn) execRevokeRolesLocked(s *sqlast.RevokeStmt) error {
	if err := c.db.validateRoleMembershipArgsLocked(s.Roles, s.Grantees); err != nil {
		return err
	}
	saved := make([]savedRoleInRoles, 0, len(s.Grantees))
	var savedSeen bytemap.Set
	savedSeen.Reserve(len(s.Grantees))
	changed := false
	for _, grantee := range s.Grantees {
		meta := c.db.catalog.Roles.get(grantee)
		if savedSeen.AddString(grantee) {
			saved = append(saved, savedRoleInRoles{role: grantee, prev: slices.Clone(meta.InRoles)})
		}
		for _, parent := range s.Roles {
			if idx := slices.Index(meta.InRoles, parent); idx >= 0 {
				meta.InRoles = slices.Delete(meta.InRoles, idx, idx+1)
				changed = true
			}
		}
	}
	if !changed {
		return nil
	}
	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			c.db.restoreRoleInRolesLocked(saved)
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (c *conn) execRevokePrivilegesLocked(s *sqlast.RevokeStmt) error {
	if err := c.db.validatePrivilegeTargetsLocked(s.Objects, s.Grantees); err != nil {
		return err
	}
	savedGrants := cloneCatalogGrants(c.db.catalog.Grants)
	changed := false
	clearMask := uint8(s.Privileges)
	for _, grantee := range s.Grantees {
		tablePrivs := c.db.catalog.Grants.get(grantee)
		if tablePrivs.len() == 0 {
			continue
		}
		for _, obj := range s.Objects {
			prev, ok := tablePrivs.find(obj)
			if !ok {
				continue
			}
			next := prev &^ clearMask
			if next != prev {
				changed = true
				if next == 0 {
					tablePrivs.remove(obj)
				} else {
					tablePrivs.set(obj, next)
				}
			}
		}
		if tablePrivs.len() == 0 {
			c.db.catalog.Grants.remove(grantee)
		}
	}
	if !changed {
		return nil
	}
	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			c.db.catalog.Grants = savedGrants
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (d *database) relationExistsLocked(name string) bool {
	if _, ok := d.tables.find(name); ok {
		return true
	}
	if _, ok := d.catalog.Views.find(name); ok {
		return true
	}
	return false
}

func cloneCatalogGrants(src *nameTable[*nameTable[uint8]]) *nameTable[*nameTable[uint8]] {
	if src.len() == 0 {
		return nil
	}
	dst := newNameTable[*nameTable[uint8]](src.len())
	for role, tbls := range src.all {
		if tbls.len() == 0 {
			continue
		}
		dst.set(role, tbls.clone())
	}
	return dst
}

// removeObjectGrantsLocked strips all table/view/matview grants for name from
// d.catalog.Grants. Returns true if any grants were removed. Caller must hold
// d.mu.Lock() and call d.publishRBACSnapshotLocked() once persisted.
func (d *database) removeObjectGrantsLocked(name string) bool {
	if d.catalog.Grants.len() == 0 {
		return false
	}
	changed := false
	for role, tbls := range d.catalog.Grants.all {
		if _, ok := tbls.find(name); ok {
			tbls.remove(name)
			changed = true
			if tbls.len() == 0 {
				d.catalog.Grants.remove(role)
			}
		}
	}
	return changed
}

// renameObjectGrantsLocked migrates all grants for oldName to newName on
// ALTER TABLE RENAME TO. Caller must hold d.mu.Lock() and call
// d.publishRBACSnapshotLocked() once persisted.
func (d *database) renameObjectGrantsLocked(oldName, newName string) bool {
	if d.catalog.Grants.len() == 0 || oldName == newName {
		return false
	}
	changed := false
	for _, tbls := range d.catalog.Grants.all {
		if mask, ok := tbls.find(oldName); ok {
			tbls.remove(oldName)
			tbls.set(newName, mask)
			changed = true
		}
	}
	return changed
}
