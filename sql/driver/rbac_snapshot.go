package driver

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/settings"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// RBACObjectKind identifies the object namespace for an RBACGrant or default
// privilege rule.
type RBACObjectKind string

const (
	RBACObjectTable    RBACObjectKind = "table"
	RBACObjectSchema   RBACObjectKind = "schema"
	RBACObjectSequence RBACObjectKind = "sequence"
	RBACObjectDatabase RBACObjectKind = "database"
)

// RBACObjectKindFromAST maps a SQL parser GrantObjectType into RBACObjectKind.
func RBACObjectKindFromAST(t sqlast.GrantObjectType) RBACObjectKind {
	switch t {
	case sqlast.GrantObjectSchema:
		return RBACObjectSchema
	case sqlast.GrantObjectSequence:
		return RBACObjectSequence
	case sqlast.GrantObjectDatabase:
		return RBACObjectDatabase
	default:
		return RBACObjectTable
	}
}

func (k RBACObjectKind) valid() bool {
	switch k {
	case RBACObjectTable, RBACObjectSchema, RBACObjectSequence, RBACObjectDatabase:
		return true
	default:
		return false
	}
}

// RBACRole is the canonical durable definition of one SQL role.
type RBACRole struct {
	Name         string     `json:"name"`
	Superuser    bool       `json:"superuser,omitempty"`
	CreateDB     bool       `json:"createdb,omitempty"`
	CreateRole   bool       `json:"createrole,omitempty"`
	CanLogin     bool       `json:"canlogin,omitempty"`
	Inherit      bool       `json:"inherit"`
	BypassRLS    bool       `json:"bypassrls,omitempty"`
	Replication  bool       `json:"replication,omitempty"`
	ConnLimit    int32      `json:"connlimit"`
	PasswordHash string     `json:"password_hash,omitempty"`
	MemberOf     []string   `json:"member_of,omitempty"`
	ValidUntil   *time.Time `json:"valid_until,omitempty"`
}

// Clone returns a deep copy of r.
func (r RBACRole) Clone() RBACRole {
	out := r
	out.MemberOf = slices.Clone(r.MemberOf)
	if r.ValidUntil != nil {
		t := r.ValidUntil.UTC()
		out.ValidUntil = &t
	}
	return out
}

// RBACGrant records a granted privilege bitmask for one grantee on one object.
type RBACGrant struct {
	Grantee    string         `json:"grantee"`
	ObjectKind RBACObjectKind `json:"object_kind"`
	ObjectName string         `json:"object_name"`
	Privileges uint8          `json:"privileges"`
}

// RBACDefaultPrivilege records a default privilege entry applied to future
// objects created in Schema by OwnerRole.
type RBACDefaultPrivilege struct {
	OwnerRole  string         `json:"owner_role,omitempty"`
	Schema     string         `json:"schema,omitempty"`
	ObjectKind RBACObjectKind `json:"object_kind"`
	Grantee    string         `json:"grantee"`
	Privileges uint8          `json:"privileges"`
}

// RBACCatalogSnapshot is the JSON-serializable, CAS-versioned state of the
// cluster-wide SQL RBAC catalog.
type RBACCatalogSnapshot struct {
	Generation        uint64                 `json:"generation"`
	Roles             []RBACRole             `json:"roles,omitempty"`
	Grants            []RBACGrant            `json:"grants,omitempty"`
	DefaultPrivileges []RBACDefaultPrivilege `json:"default_privileges,omitempty"`
	// Settings holds the ALTER SYSTEM, ALTER DATABASE and ALTER ROLE ... SET
	// defaults, so they replicate and persist with the roles they name.
	Settings settings.Catalog `json:"settings,omitzero"`
}

// Clone returns a deep copy of s.
func (s RBACCatalogSnapshot) Clone() RBACCatalogSnapshot {
	out := RBACCatalogSnapshot{
		Generation: s.Generation,
	}
	if len(s.Roles) != 0 {
		out.Roles = make([]RBACRole, len(s.Roles))
		for i := range s.Roles {
			out.Roles[i] = s.Roles[i].Clone()
		}
	}
	if len(s.Grants) != 0 {
		out.Grants = slices.Clone(s.Grants)
	}
	if len(s.DefaultPrivileges) != 0 {
		out.DefaultPrivileges = slices.Clone(s.DefaultPrivileges)
	}
	out.Settings = s.Settings.Clone()
	return out
}

// Normalize sorts all slices canonically and deduplicates MemberOf lists so
// equivalent snapshots serialize to identical bytes.
func (s *RBACCatalogSnapshot) Normalize() {
	if s == nil {
		return
	}
	s.Settings.Normalize()
	for i := range s.Roles {
		if len(s.Roles[i].MemberOf) > 1 {
			slices.Sort(s.Roles[i].MemberOf)
			s.Roles[i].MemberOf = slices.Compact(s.Roles[i].MemberOf)
		}
		if s.Roles[i].ValidUntil != nil {
			t := s.Roles[i].ValidUntil.UTC()
			s.Roles[i].ValidUntil = &t
		}
	}
	slices.SortFunc(s.Roles, func(a, b RBACRole) int {
		return strings.Compare(a.Name, b.Name)
	})
	if len(s.Grants) > 0 {
		filtered := s.Grants[:0]
		for _, g := range s.Grants {
			if g.Privileges != 0 {
				filtered = append(filtered, g)
			}
		}
		s.Grants = filtered
		slices.SortFunc(s.Grants, func(a, b RBACGrant) int {
			if c := strings.Compare(a.Grantee, b.Grantee); c != 0 {
				return c
			}
			if c := strings.Compare(string(a.ObjectKind), string(b.ObjectKind)); c != 0 {
				return c
			}
			return strings.Compare(a.ObjectName, b.ObjectName)
		})
	}
	if len(s.DefaultPrivileges) > 0 {
		filtered := s.DefaultPrivileges[:0]
		for _, d := range s.DefaultPrivileges {
			if d.Privileges != 0 {
				filtered = append(filtered, d)
			}
		}
		s.DefaultPrivileges = filtered
		slices.SortFunc(s.DefaultPrivileges, func(a, b RBACDefaultPrivilege) int {
			if c := strings.Compare(a.OwnerRole, b.OwnerRole); c != 0 {
				return c
			}
			if c := strings.Compare(a.Schema, b.Schema); c != 0 {
				return c
			}
			if c := strings.Compare(string(a.ObjectKind), string(b.ObjectKind)); c != 0 {
				return c
			}
			return strings.Compare(a.Grantee, b.Grantee)
		})
	}
}

// Validate checks every structural, referential, password-format, and DAG
// acyclicity invariant of s.
func (s RBACCatalogSnapshot) Validate() error {
	if err := checkCatalogRoleCount(len(s.Roles)); err != nil {
		return err
	}
	var roleMap bytemap.Table[*RBACRole]
	roleMap.Reserve(len(s.Roles))
	for i := range s.Roles {
		r := &s.Roles[i]
		if r.Name == "" || len(r.Name) > maxCatalogTableNameBytes || eqFoldASCII(r.Name, sqlast.PublicRole) {
			return fmt.Errorf("vibedb: invalid SQL role name %q", r.Name)
		}
		if roleMap.Has(byteview.Bytes(r.Name)) {
			return fmt.Errorf("vibedb: duplicate SQL role %q", r.Name)
		}
		if r.ConnLimit < -1 {
			return fmt.Errorf("vibedb: SQL role %q has invalid connection limit %d", r.Name, r.ConnLimit)
		}
		if r.PasswordHash != "" {
			if _, _, _, _, err := ParseSCRAMSHA256(r.PasswordHash); err != nil {
				return fmt.Errorf("vibedb: SQL role %q has invalid SCRAM password hash: %w", r.Name, err)
			}
		}
		roleMap.Put(byteview.Bytes(r.Name), r)
	}
	for _, r := range s.Roles {
		for _, parent := range r.MemberOf {
			if !roleMap.Has(byteview.Bytes(parent)) {
				return fmt.Errorf("vibedb: SQL role %q references unknown parent role %q", r.Name, parent)
			}
		}
	}
	var visited bytemap.Set
	visited.Reserve(len(s.Roles))
	var stack []string
	for i := range s.Roles {
		name := s.Roles[i].Name
		visited.Reset()
		if rbacRoleHasAncestor(&roleMap, &visited, &stack, name, name) {
			return fmt.Errorf("%w: role %q is in a membership cycle", ErrRoleCycle, name)
		}
	}
	seenGrants := bytemap.NewSet(len(s.Grants))
	var grantBuf []byte
	for _, g := range s.Grants {
		if g.Grantee != sqlast.PublicRole {
			if !roleMap.Has(byteview.Bytes(g.Grantee)) {
				return fmt.Errorf("vibedb: SQL RBAC grant references unknown role %q", g.Grantee)
			}
		}
		if !g.ObjectKind.valid() {
			return fmt.Errorf("vibedb: invalid SQL RBAC grant object kind %q", g.ObjectKind)
		}
		if g.ObjectName == "" || len(g.ObjectName) > maxCatalogTableNameBytes {
			return fmt.Errorf("vibedb: invalid SQL RBAC grant object name %q", g.ObjectName)
		}
		if g.Privileges == 0 || g.Privileges&^uint8(sqlast.PrivAllAny) != 0 {
			return fmt.Errorf("vibedb: invalid SQL RBAC privilege bitmask %d", g.Privileges)
		}
		grantBuf = append(grantBuf[:0], g.Grantee...)
		grantBuf = append(grantBuf, 0)
		grantBuf = append(grantBuf, g.ObjectKind...)
		grantBuf = append(grantBuf, 0)
		grantBuf = append(grantBuf, g.ObjectName...)
		if !seenGrants.Add(grantBuf) {
			return fmt.Errorf("vibedb: duplicate SQL RBAC grant for (%q, %s, %q)", g.Grantee, g.ObjectKind, g.ObjectName)
		}
	}
	for _, dp := range s.DefaultPrivileges {
		if dp.OwnerRole != "" {
			if !roleMap.Has(byteview.Bytes(dp.OwnerRole)) {
				return fmt.Errorf("vibedb: default privilege references unknown owner role %q", dp.OwnerRole)
			}
		}
		if dp.Grantee != sqlast.PublicRole {
			if !roleMap.Has(byteview.Bytes(dp.Grantee)) {
				return fmt.Errorf("vibedb: default privilege references unknown grantee %q", dp.Grantee)
			}
		}
		if !dp.ObjectKind.valid() {
			return fmt.Errorf("vibedb: invalid default privilege object kind %q", dp.ObjectKind)
		}
		if dp.Privileges == 0 || dp.Privileges&^uint8(sqlast.PrivAllAny) != 0 {
			return fmt.Errorf("vibedb: invalid default privilege bitmask %d", dp.Privileges)
		}
	}
	if err := s.Settings.Validate(); err != nil {
		return fmt.Errorf("vibedb: invalid SQL setting defaults: %w", err)
	}
	for _, row := range s.Settings.DBRole {
		if row.Role != "" {
			if !roleMap.Has(byteview.Bytes(row.Role)) {
				return fmt.Errorf("vibedb: setting defaults reference unknown role %q", row.Role)
			}
		}
	}
	return nil
}

func rbacRoleHasAncestor(roles *bytemap.Table[*RBACRole], visited *bytemap.Set, stackBuf *[]string, start, target string) bool {
	if visited == nil {
		visited = bytemap.NewSet(0)
	}
	var stack []string
	if stackBuf != nil {
		stack = (*stackBuf)[:0]
	}
	stack = append(stack, start)
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		r, _ := roles.Get(byteview.Bytes(cur))
		if r == nil {
			continue
		}
		for _, parent := range r.MemberOf {
			if parent == target {
				if stackBuf != nil {
					*stackBuf = stack
				}
				return true
			}
			if visited.Add(byteview.Bytes(parent)) {
				stack = append(stack, parent)
			}
		}
	}
	if stackBuf != nil {
		*stackBuf = stack
	}
	return false
}

// RoleByName looks up one role by exact name in s.
func (s RBACCatalogSnapshot) RoleByName(name string) (RBACRole, bool) {
	for i := range s.Roles {
		if s.Roles[i].Name == name {
			return s.Roles[i].Clone(), true
		}
	}
	return RBACRole{}, false
}

// EncodeCheckedRBACSnapshot canonicalizes, validates, JSON-encodes, and appends
// a trailing SHA-256 checksum to snap.
func EncodeCheckedRBACSnapshot(snap RBACCatalogSnapshot) ([]byte, error) {
	cp := snap.Clone()
	cp.Normalize()
	if err := cp.Validate(); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(cp)
	if err != nil {
		return nil, err
	}
	if len(payload)+sha256.Size > maxRBACSnapshotBytes {
		return nil, fmt.Errorf("vibedb: RBAC catalog snapshot exceeds %d byte limit", maxRBACSnapshotBytes)
	}
	sum := sha256.Sum256(payload)
	frame := make([]byte, len(payload)+sha256.Size)
	copy(frame, payload)
	copy(frame[len(payload):], sum[:])
	return frame, nil
}

// DecodeCheckedRBACSnapshot verifies the trailing SHA-256 checksum, decodes
// JSON, and validates all RBAC catalog invariants.
func DecodeCheckedRBACSnapshot(raw []byte) (RBACCatalogSnapshot, error) {
	if len(raw) <= sha256.Size || len(raw) > maxRBACSnapshotBytes {
		return RBACCatalogSnapshot{}, fmt.Errorf("%w: invalid frame size %d", ErrCorruptRBACState, len(raw))
	}
	payload := raw[:len(raw)-sha256.Size]
	trailer := raw[len(raw)-sha256.Size:]
	sum := sha256.Sum256(payload)
	if !bytes.Equal(sum[:], trailer) {
		return RBACCatalogSnapshot{}, fmt.Errorf("%w: sha256 checksum mismatch", ErrCorruptRBACState)
	}
	var snap RBACCatalogSnapshot
	if err := json.Unmarshal(payload, &snap); err != nil {
		return RBACCatalogSnapshot{}, fmt.Errorf("%w: json decode: %v", ErrCorruptRBACState, err)
	}
	if err := snap.Validate(); err != nil {
		return RBACCatalogSnapshot{}, fmt.Errorf("%w: %v", ErrCorruptRBACState, err)
	}
	snap.Normalize()
	return snap, nil
}
