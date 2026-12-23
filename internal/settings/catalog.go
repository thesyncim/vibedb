package settings

import (
	"fmt"
	"slices"
	"strings"
)

// Entry is one persisted name=value default. Name is the canonical spelling
// (the registered name, or the lower-cased custom name) and Value the
// canonical text.
type Entry struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// DBRoleEntry is one row of pg_db_role_setting: the defaults that apply to a
// database, a role, a role within a database, or (both empty) every role.
type DBRoleEntry struct {
	Database string  `json:"database,omitempty"`
	Role     string  `json:"role,omitempty"`
	Config   []Entry `json:"config"`
}

// Catalog is the persisted, cluster-wide set of setting defaults. It is stored
// in the replicated SQL catalog, so every gateway and every restart resolves
// the same defaults. The zero value holds none.
type Catalog struct {
	// System holds ALTER SYSTEM values.
	System []Entry `json:"system,omitempty"`
	// DBRole holds ALTER DATABASE / ALTER ROLE ... SET values.
	DBRole []DBRoleEntry `json:"db_role,omitempty"`
}

// Empty reports whether c holds no defaults.
func (c Catalog) Empty() bool { return len(c.System) == 0 && len(c.DBRole) == 0 }

// Clone returns a deep copy of c.
func (c Catalog) Clone() Catalog {
	out := Catalog{System: slices.Clone(c.System)}
	if len(c.DBRole) != 0 {
		out.DBRole = make([]DBRoleEntry, len(c.DBRole))
		for i, row := range c.DBRole {
			out.DBRole[i] = DBRoleEntry{Database: row.Database, Role: row.Role, Config: slices.Clone(row.Config)}
		}
	}
	return out
}

// TargetKind is the scope an ALTER ... SET writes.
type TargetKind uint8

const (
	// TargetSystem is ALTER SYSTEM.
	TargetSystem TargetKind = iota + 1
	// TargetDBRole is ALTER DATABASE and ALTER ROLE; Database and Role select
	// the row (empty means all).
	TargetDBRole
)

// Target identifies where an ALTER ... SET or RESET writes.
type Target struct {
	Kind     TargetKind
	Database string
	Role     string
}

// Statement returns the SQL statement that writes t, for messages.
func (t Target) Statement() string {
	switch {
	case t.Kind == TargetSystem:
		return "ALTER SYSTEM"
	case t.Role == "" && t.Database != "":
		return "ALTER DATABASE"
	}
	return "ALTER ROLE"
}

func (t Target) source() Source {
	switch {
	case t.Kind == TargetSystem:
		return SourceSystem
	case t.Database != "" && t.Role != "":
		return SourceDatabaseUser
	case t.Role != "":
		return SourceUser
	case t.Database != "":
		return SourceDatabase
	}
	return SourceGlobal
}

func setEntry(list []Entry, name, value string) ([]Entry, bool) {
	for i := range list {
		if list[i].Name == name {
			if list[i].Value == value {
				return list, false
			}
			list[i].Value = value
			return list, true
		}
	}
	list = append(list, Entry{Name: name, Value: value})
	slices.SortFunc(list, func(a, b Entry) int { return strings.Compare(a.Name, b.Name) })
	return list, true
}

func removeEntry(list []Entry, name string) ([]Entry, bool) {
	if name == "" {
		return nil, len(list) != 0
	}
	for i := range list {
		if list[i].Name == name {
			return slices.Delete(list, i, i+1), true
		}
	}
	return list, false
}

func (c *Catalog) row(db, role string) int {
	for i := range c.DBRole {
		if c.DBRole[i].Database == db && c.DBRole[i].Role == role {
			return i
		}
	}
	return -1
}

// Set stores name=value at t. name and value must already be canonical (see
// [CheckAlter]). It reports whether c changed.
func (c *Catalog) Set(t Target, name, value string) bool {
	if t.Kind == TargetSystem {
		var changed bool
		c.System, changed = setEntry(c.System, name, value)
		return changed
	}
	i := c.row(t.Database, t.Role)
	if i < 0 {
		c.DBRole = append(c.DBRole, DBRoleEntry{Database: t.Database, Role: t.Role})
		i = len(c.DBRole) - 1
	}
	var changed bool
	c.DBRole[i].Config, changed = setEntry(c.DBRole[i].Config, name, value)
	c.normalizeRows()
	return changed
}

// Reset removes name at t, or every name when name is empty (RESET ALL). It
// reports whether c changed.
func (c *Catalog) Reset(t Target, name string) bool {
	if t.Kind == TargetSystem {
		var changed bool
		c.System, changed = removeEntry(c.System, name)
		return changed
	}
	i := c.row(t.Database, t.Role)
	if i < 0 {
		return false
	}
	var changed bool
	c.DBRole[i].Config, changed = removeEntry(c.DBRole[i].Config, name)
	c.normalizeRows()
	return changed
}

// DropRole removes every default of role, as DROP ROLE removes its
// pg_db_role_setting rows.
func (c *Catalog) DropRole(role string) bool {
	return c.dropRows(func(r DBRoleEntry) bool { return r.Role == role })
}

// DropDatabase removes every default of db.
func (c *Catalog) DropDatabase(db string) bool {
	return c.dropRows(func(r DBRoleEntry) bool { return r.Database == db })
}

// RenameRole moves role's defaults to newName.
func (c *Catalog) RenameRole(role, newName string) bool {
	changed := false
	for i := range c.DBRole {
		if c.DBRole[i].Role == role {
			c.DBRole[i].Role = newName
			changed = true
		}
	}
	if changed {
		c.normalizeRows()
	}
	return changed
}

func (c *Catalog) dropRows(match func(DBRoleEntry) bool) bool {
	n := len(c.DBRole)
	c.DBRole = slices.DeleteFunc(c.DBRole, match)
	if len(c.DBRole) == 0 {
		c.DBRole = nil
	}
	return len(c.DBRole) != n
}

func (c *Catalog) normalizeRows() {
	c.DBRole = slices.DeleteFunc(c.DBRole, func(r DBRoleEntry) bool { return len(r.Config) == 0 })
	if len(c.DBRole) == 0 {
		c.DBRole = nil
		return
	}
	slices.SortFunc(c.DBRole, func(a, b DBRoleEntry) int {
		if x := strings.Compare(a.Database, b.Database); x != 0 {
			return x
		}
		return strings.Compare(a.Role, b.Role)
	})
}

// Normalize sorts c canonically so equal catalogs encode identically.
func (c *Catalog) Normalize() {
	if len(c.System) == 0 {
		c.System = nil
	}
	slices.SortFunc(c.System, func(a, b Entry) int { return strings.Compare(a.Name, b.Name) })
	for i := range c.DBRole {
		slices.SortFunc(c.DBRole[i].Config, func(a, b Entry) int { return strings.Compare(a.Name, b.Name) })
	}
	c.normalizeRows()
}

func isLowerSettingName(name string) bool {
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 0x80 {
			return name == strings.ToLower(name)
		}
		if c >= 'A' && c <= 'Z' {
			return false
		}
	}
	return true
}

// Validate checks that every entry names a known or custom setting with a
// valid canonical value and that no row or name repeats.
func (c Catalog) Validate() error {
	check := func(where string, list []Entry) error {
		for i, e := range list {
			if i > 0 && list[i-1].Name >= e.Name {
				return fmt.Errorf("settings: %s entries are not sorted and unique at %q", where, e.Name)
			}
			if s, ok := Lookup(e.Name); ok {
				if s.Name != e.Name {
					return fmt.Errorf("settings: %s entry %q is not canonically named", where, e.Name)
				}
				if _, err := s.Parse(e.Value); err != nil {
					return fmt.Errorf("settings: %s entry %q: %w", where, e.Name, err)
				}
				continue
			}
			if !IsCustomName(e.Name) || !isLowerSettingName(e.Name) {
				return fmt.Errorf("settings: %s entry %q is not a known or custom setting", where, e.Name)
			}
		}
		return nil
	}
	if err := check("ALTER SYSTEM", c.System); err != nil {
		return err
	}
	for i, row := range c.DBRole {
		if len(row.Config) == 0 {
			return fmt.Errorf("settings: empty default row for database %q role %q", row.Database, row.Role)
		}
		if i > 0 {
			prev := c.DBRole[i-1]
			if prev.Database > row.Database || prev.Database == row.Database && prev.Role >= row.Role {
				return fmt.Errorf("settings: default rows are not sorted and unique at database %q role %q", row.Database, row.Role)
			}
		}
		if err := check("ALTER ROLE/DATABASE", row.Config); err != nil {
			return err
		}
	}
	return nil
}

// Applied is one default in effect for a session, with its source.
type Applied struct {
	Name   string
	Value  string
	Source Source
}

// Resolve appends to dst the catalog defaults that apply to a session of role
// in db, lowest precedence first, so applying them in order leaves each name
// at its highest-precedence value. ALTER SYSTEM values come first; a caller
// that has server flags applies them after the SourceSystem entries.
func (c Catalog) Resolve(db, role string, dst []Applied) []Applied {
	for _, e := range c.System {
		dst = append(dst, Applied{Name: e.Name, Value: e.Value, Source: SourceSystem})
	}
	add := func(db, role string, src Source) {
		if i := c.row(db, role); i >= 0 {
			for _, e := range c.DBRole[i].Config {
				dst = append(dst, Applied{Name: e.Name, Value: e.Value, Source: src})
			}
		}
	}
	add("", "", SourceGlobal)
	if db != "" {
		add(db, "", SourceDatabase)
	}
	if role != "" {
		add("", role, SourceUser)
	}
	if db != "" && role != "" {
		add(db, role, SourceDatabaseUser)
	}
	return dst
}

// CheckAlter validates an ALTER SYSTEM / DATABASE / ROLE ... SET name = raw
// (or RESET name when reset is true) and returns the canonical name and value
// to store. superuser reports whether the caller is a superuser.
func CheckAlter(t Target, name, raw string, reset, superuser bool) (string, string, error) {
	s, ok := Lookup(name)
	if !ok {
		canonical := strings.ToLower(name)
		if !IsCustomName(canonical) {
			return "", "", &Error{
				Code:    SQLStateUndefinedObject,
				Message: fmt.Sprintf("unrecognized configuration parameter %q", name),
			}
		}
		if reservedPrefix(canonical) {
			return "", "", &Error{
				Code:    SQLStateInvalidName,
				Message: fmt.Sprintf("invalid configuration parameter name %q", name),
				Hint:    fmt.Sprintf("%q is a reserved prefix.", strings.SplitN(canonical, ".", 2)[0]),
			}
		}
		if !superuser {
			// A placeholder's eventual context is unknown; PostgreSQL treats
			// it as superuser-only until defined.
			return "", "", privilegeError(name, t)
		}
		if reset {
			return canonical, "", nil
		}
		return canonical, strings.TrimSpace(trimQuotes(raw)), nil
	}
	switch {
	case s.Context == ContextInternal || s.Context == ContextPostmaster && t.Kind != TargetSystem:
		return "", "", &Error{
			Code:    SQLStateCantChangeRuntimeParam,
			Message: fmt.Sprintf("parameter %q cannot be changed", s.Name),
		}
	case s.Context == ContextSighup && t.Kind != TargetSystem:
		return "", "", &Error{
			Code:    SQLStateCantChangeRuntimeParam,
			Message: fmt.Sprintf("parameter %q cannot be changed now", s.Name),
			Hint:    "Set it cluster-wide with ALTER SYSTEM.",
		}
	}
	if !superuser && (t.Kind == TargetSystem || s.Context == ContextSuperuser || s.Context == ContextSuperuserBackend) {
		return "", "", privilegeError(s.Name, t)
	}
	if reset {
		return s.Name, "", nil
	}
	v, err := s.Parse(raw)
	if err != nil {
		return "", "", err
	}
	return s.Name, v.Text, nil
}

// CheckSet validates a session SET name = raw. superuser reports whether the
// session's current role is a superuser.
func CheckSet(s *Setting, superuser bool) error {
	switch s.Context {
	case ContextInternal:
		return &Error{Code: SQLStateCantChangeRuntimeParam,
			Message: fmt.Sprintf("parameter %q cannot be changed", s.Name)}
	case ContextPostmaster:
		return &Error{Code: SQLStateCantChangeRuntimeParam,
			Message: fmt.Sprintf("parameter %q cannot be changed without restarting the server", s.Name)}
	case ContextSighup:
		return &Error{Code: SQLStateCantChangeRuntimeParam,
			Message: fmt.Sprintf("parameter %q cannot be changed now", s.Name),
			Hint:    "Set it cluster-wide with ALTER SYSTEM."}
	case ContextSuperuserBackend, ContextBackend:
		return &Error{Code: SQLStateCantChangeRuntimeParam,
			Message: fmt.Sprintf("parameter %q cannot be set after connection start", s.Name),
			Hint:    "Set it with ALTER ROLE or ALTER DATABASE; it applies to new connections."}
	case ContextSuperuser:
		if !superuser {
			return &Error{Code: SQLStateInsufficientPrivilege,
				Message: fmt.Sprintf("permission denied to set parameter %q", s.Name)}
		}
	}
	return nil
}

func privilegeError(name string, t Target) *Error {
	return &Error{
		Code:    SQLStateInsufficientPrivilege,
		Message: fmt.Sprintf("permission denied to set parameter %q", name),
		Hint:    "Only a superuser may set this parameter with " + t.Statement() + ".",
	}
}

func trimQuotes(raw string) string {
	t := strings.TrimSpace(raw)
	if n := len(t); n >= 2 && (t[0] == '\'' && t[n-1] == '\'' || t[0] == '"' && t[n-1] == '"') {
		return t[1 : n-1]
	}
	return t
}

// IsZero reports whether c holds no defaults, for the omitzero JSON option.
func (c Catalog) IsZero() bool { return c.Empty() }
