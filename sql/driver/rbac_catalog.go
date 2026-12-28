package driver

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

func appendRoleMeta(w vibejson.TrustedAppender, meta *roleMeta) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	first := true
	comma := func() {
		if !first {
			w = w.RawByteUnchecked(',')
		}
		first = false
	}
	if meta.Superuser {
		comma()
		w = w.RawUnchecked(`"superuser":true`)
	}
	if meta.Login {
		comma()
		w = w.RawUnchecked(`"login":true`)
	}
	if meta.CreateDB {
		comma()
		w = w.RawUnchecked(`"createdb":true`)
	}
	if meta.CreateRole {
		comma()
		w = w.RawUnchecked(`"createrole":true`)
	}
	if meta.NoInherit {
		comma()
		w = w.RawUnchecked(`"no_inherit":true`)
	}
	if meta.BypassRLS {
		comma()
		w = w.RawUnchecked(`"bypassrls":true`)
	}
	if meta.Replication {
		comma()
		w = w.RawUnchecked(`"replication":true`)
	}
	if meta.HasConnLimit || meta.ConnLimit != 0 {
		comma()
		w = w.RawUnchecked(`"connlimit":`).Int(int64(meta.ConnLimit))
	}
	if meta.PasswordHash != "" {
		comma()
		w = w.RawUnchecked(`"password_hash":`).String(meta.PasswordHash)
	}
	if meta.ValidUntil != "" {
		comma()
		w = w.RawUnchecked(`"valid_until":`).String(meta.ValidUntil)
	}
	if len(meta.InRoles) != 0 {
		comma()
		w = w.RawUnchecked(`"in_roles":`)
		w = appendStringArray(w, meta.InRoles)
	}
	return w.RawByteUnchecked('}')
}

func appendCatalogGrants(w vibejson.TrustedAppender, grants *nameTable[*nameTable[uint8]]) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	var roles [linearNameLimit]string
	roleNames := slices.Grow(roles[:0], grants.len())
	for role, tablePrivs := range grants.all {
		if tablePrivs.len() != 0 {
			roleNames = append(roleNames, role)
		}
	}
	slices.Sort(roleNames)
	for i, role := range roleNames {
		if i != 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.String(role).RawUnchecked(":{")
		tablePrivs := grants.get(role)
		var objects [linearNameLimit]string
		tables := slices.Grow(objects[:0], tablePrivs.len())
		for tbl, mask := range tablePrivs.all {
			if mask != 0 {
				tables = append(tables, tbl)
			}
		}
		slices.Sort(tables)
		for j, tbl := range tables {
			if j != 0 {
				w = w.RawByteUnchecked(',')
			}
			w = w.String(tbl).RawByteUnchecked(':').Uint(uint64(tablePrivs.get(tbl)))
		}
		w = w.RawByteUnchecked('}')
	}
	return w.RawByteUnchecked('}')
}

func validateCatalogRoleName(name string) error {
	if len(name) == 0 || len(name) > maxCatalogTableNameBytes {
		return errors.New("vibedb: SQL catalog role name is invalid")
	}
	if strings.EqualFold(name, sqlast.PublicRole) {
		return errors.New("vibedb: SQL catalog role cannot be named PUBLIC")
	}
	return nil
}

func decodeRoleMetaVibe(c *vibejson.DecodeCursor, dst *roleMeta) error {
	if err := c.BeginObject("SQL catalog role metadata"); err != nil {
		return errors.New("vibedb: SQL catalog role metadata must be a JSON object")
	}
	var decoded roleMeta
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := roleMetaFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("role metadata", name)
		}
		if err := markCatalogField(&seen, index, "role metadata", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = c.Bool(&decoded.Superuser)
		case 1:
			err = c.Bool(&decoded.Login)
		case 2:
			err = c.Bool(&decoded.CreateDB)
		case 3:
			err = decodeStringListVibe(c, &decoded.InRoles, maxCatalogRoles, "role in_roles")
		case 4:
			err = c.Bool(&decoded.CreateRole)
		case 5:
			err = c.Bool(&decoded.NoInherit)
		case 6:
			err = c.Bool(&decoded.BypassRLS)
		case 7:
			err = c.Bool(&decoded.Replication)
		case 8:
			var limit int64
			err = c.Int(&limit)
			if err == nil {
				if limit < -1 || limit > (1<<31)-1 {
					return fmt.Errorf("vibedb: invalid role connlimit %d", limit)
				}
				decoded.HasConnLimit = true
				decoded.ConnLimit = int32(limit)
			}
		case 9:
			err = c.String(&decoded.PasswordHash)
			if err == nil {
				decoded.PasswordHash = strings.Clone(decoded.PasswordHash)
			}
		case 10:
			err = c.String(&decoded.ValidUntil)
			if err == nil {
				decoded.ValidUntil = strings.Clone(decoded.ValidUntil)
			}
		}
		if err != nil {
			return err
		}
	}
	*dst = decoded
	return nil
}

func decodeCatalogGrants(c *vibejson.DecodeCursor, dst **nameTable[*nameTable[uint8]]) error {
	if err := c.BeginObject("SQL catalog grants"); err != nil {
		return errors.New("vibedb: SQL catalog grants must be a JSON object")
	}
	decoded := newNameTable[*nameTable[uint8]](0)
	for first := true; ; first = false {
		roleName, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if _, duplicate := decoded.find(roleName); duplicate {
			return duplicateCatalogMember("grants", roleName)
		}
		if len(roleName) == 0 || len(roleName) > maxCatalogTableNameBytes {
			return errors.New("vibedb: SQL catalog grant role name is invalid")
		}
		// Allow at most maxCatalogRoles + 1 (for PUBLIC).
		if decoded.len()+1 > maxCatalogRoles+1 {
			return ErrTooManyRoles
		}
		if err := c.BeginObject("SQL catalog role grants"); err != nil {
			return fmt.Errorf("vibedb: SQL catalog grants for role %q must be a JSON object", roleName)
		}
		tablePrivs := newNameTable[uint8](0)
		for tFirst := true; ; tFirst = false {
			tblName, tOk, tErr := c.NextField(tFirst)
			if tErr != nil {
				return tErr
			}
			if !tOk {
				break
			}
			if _, dup := tablePrivs.find(tblName); dup {
				return duplicateCatalogMember("grants."+roleName, tblName)
			}
			if len(tblName) == 0 || len(tblName) > maxCatalogTableNameBytes {
				return errors.New("vibedb: SQL catalog grant object name is invalid")
			}
			var mask uint64
			if err := c.Uint(&mask); err != nil {
				return fmt.Errorf("grant %q on %q: %w", roleName, tblName, err)
			}
			if mask == 0 || mask > uint64(sqlast.PrivAllAny) {
				return fmt.Errorf("vibedb: SQL catalog grant bitmask %d for role %q on %q is invalid", mask, roleName, tblName)
			}
			tablePrivs.set(strings.Clone(tblName), uint8(mask))
		}
		if tablePrivs.len() != 0 {
			decoded.set(strings.Clone(roleName), tablePrivs)
		}
	}
	*dst = decoded
	return nil
}

func (d *database) loadRBACCatalogLocked() error {
	if err := validateRBACCatalog(d.catalog.Roles, d.catalog.Grants); err != nil {
		return err
	}
	d.publishRBACSnapshotLocked()
	return nil
}

func validateRBACCatalog(roles *nameTable[*roleMeta], grants *nameTable[*nameTable[uint8]]) error {
	if err := checkCatalogRoleCount(roles.len()); err != nil {
		return err
	}
	for name, meta := range roles.all {
		if name == "" || strings.EqualFold(name, sqlast.PublicRole) {
			return fmt.Errorf("vibedb: invalid SQL role name %q", name)
		}
		if meta == nil {
			return fmt.Errorf("vibedb: SQL role %q metadata is null", name)
		}
		for _, parent := range meta.InRoles {
			if _, ok := roles.find(parent); !ok {
				return fmt.Errorf("vibedb: SQL role %q references unknown parent role %q", name, parent)
			}
		}
	}
	// Verify acyclicity across all roles.
	for name := range roles.all {
		if roleHasAncestor(roles, name, name) {
			return fmt.Errorf("%w: role %q is in a membership cycle", ErrRoleCycle, name)
		}
	}
	for grantee, tablePrivs := range grants.all {
		if grantee != sqlast.PublicRole {
			if _, ok := roles.find(grantee); !ok {
				return fmt.Errorf("vibedb: SQL catalog grant references unknown role %q", grantee)
			}
		}
		for tbl, mask := range tablePrivs.all {
			if tbl == "" || mask == 0 || mask & ^uint8(sqlast.PrivAllAny) != 0 {
				return fmt.Errorf("vibedb: invalid SQL privilege bitmask %d for role %q on %q", mask, grantee, tbl)
			}
		}
	}
	return nil
}

// roleHasAncestor reports whether start transitively inherits from target
// (following InRoles edges). Used both for cycle detection on GRANT roleA TO roleB
// (check if roleA already has ancestor roleB) and for catalog validation.
func roleHasAncestor(roles *nameTable[*roleMeta], start, target string) bool {
	var visitedBuf [8]string
	visited := visitedBuf[:0]
	var overflow bytemap.Set
	var stackBuf [8]string
	stack := append(stackBuf[:0], start)
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		meta := roles.get(cur)
		if meta == nil {
			continue
		}
		for _, parent := range meta.InRoles {
			if parent == target {
				return true
			}
			if len(visited) < len(visitedBuf) {
				if slices.Contains(visited, parent) {
					continue
				}
				visited = append(visited, parent)
				stack = append(stack, parent)
				continue
			}
			if overflow.Len() == 0 {
				overflow.Reserve(len(visited) * 2)
				for _, v := range visited {
					overflow.AddString(v)
				}
			}
			if overflow.AddString(parent) {
				stack = append(stack, parent)
			}
		}
	}
	return false
}

func mergeRBACPrivs(dst *bytemap.Table[uint8], src *nameTable[uint8]) {
	if dst.Len() == 0 {
		for tbl, mask := range src.all {
			if mask != 0 {
				dst.PutString(tbl, mask)
			}
		}
		return
	}
	for tbl, mask := range src.all {
		if mask == 0 {
			continue
		}
		if ptr, ok := dst.GetPtrString(tbl); ok {
			*ptr |= mask
		} else {
			dst.PutString(tbl, mask)
		}
	}
}

// buildRBACSnapshot constructs an immutable, pre-flattened rbacSnapshot from
// the current catalog roles and grants. Every role's privs map contains the
// bitwise OR of its direct grants, all transitively inherited parent role
// grants, and PUBLIC grants, enabling O(1), 0-alloc, lock-free checks.
func buildRBACSnapshot(roles *nameTable[*roleMeta], grants *nameTable[*nameTable[uint8]]) *rbacSnapshot {
	snap := &rbacSnapshot{}
	pub := grants.get(sqlast.PublicRole)
	if pub.len() != 0 {
		snap.publicPrivs.Reserve(pub.len())
		for tbl, mask := range pub.all {
			if mask != 0 {
				snap.publicPrivs.PutString(tbl, mask)
			}
		}
	}
	if roles.len() == 0 {
		return snap
	}
	snap.roleIndex.Reserve(roles.len())
	snap.roles = make([]rbacRoleEntry, 0, roles.len())

	var inherited bytemap.Set
	defer inherited.Close()
	var stack []string
	var inheritedNames []string
	for name, meta := range roles.all {
		entry := rbacRoleEntry{
			superuser: meta.Superuser,
		}
		// Compute transitive parent closure (DFS) for SET ROLE authorization.
		if len(meta.InRoles) != 0 {
			entry.memberOf.Reserve(len(meta.InRoles))
			stack = stack[:0]
			for _, p := range meta.InRoles {
				if entry.memberOf.AddString(p) {
					stack = append(stack, p)
				}
			}
			for len(stack) > 0 {
				cur := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				if pMeta := roles.get(cur); pMeta != nil {
					for _, gp := range pMeta.InRoles {
						if entry.memberOf.AddString(gp) {
							stack = append(stack, gp)
						}
					}
				}
			}
		}

		// Pre-flatten all effective table privileges for this role:
		// PUBLIC | direct(name) | union(direct(parent) for inherited parents).
		if !meta.Superuser {
			inherited.Reset()
			inheritedNames = inheritedNames[:0]
			if !meta.NoInherit && len(meta.InRoles) != 0 {
				stack = stack[:0]
				for _, p := range meta.InRoles {
					if inherited.AddString(p) {
						inheritedNames = append(inheritedNames, p)
						stack = append(stack, p)
					}
				}
				for len(stack) > 0 {
					cur := stack[len(stack)-1]
					stack = stack[:len(stack)-1]
					if pMeta := roles.get(cur); pMeta != nil && !pMeta.NoInherit {
						for _, gp := range pMeta.InRoles {
							if inherited.AddString(gp) {
								inheritedNames = append(inheritedNames, gp)
								stack = append(stack, gp)
							}
						}
					}
				}
			}
			own := grants.get(name)
			privCap := pub.len() + own.len()
			for _, parent := range inheritedNames {
				privCap += grants.get(parent).len()
			}
			if privCap > 0 {
				entry.privs.Reserve(privCap)
				if pub.len() != 0 {
					mergeRBACPrivs(&entry.privs, pub)
				}
				if own.len() != 0 {
					mergeRBACPrivs(&entry.privs, own)
				}
				for _, parent := range inheritedNames {
					if pg := grants.get(parent); pg.len() != 0 {
						mergeRBACPrivs(&entry.privs, pg)
					}
				}
			}
		}
		snap.roleIndex.PutString(name, uint32(len(snap.roles)))
		snap.roles = append(snap.roles, entry)
	}
	return snap
}

func (d *database) publishRBACSnapshotLocked() {
	snap := buildRBACSnapshot(d.catalog.Roles, d.catalog.Grants)
	// An embedded connection runs as the built-in administrator, so only
	// ALTER SYSTEM and ALTER ROLE ALL defaults apply to it.
	snap.settingDefaults = d.catalog.Settings.Resolve("", "", nil)
	d.rbac.Store(snap)
}
