package sql

// TablePrivilege is a compact bitmask of table-level SQL privileges.
type TablePrivilege uint8

const (
	// PrivSelect permits SELECT on a table, view, or materialized view.
	PrivSelect TablePrivilege = 1 << iota
	// PrivInsert permits INSERT into a table.
	PrivInsert
	// PrivUpdate permits UPDATE on a table.
	PrivUpdate
	// PrivDelete permits DELETE from a table.
	PrivDelete
	// PrivTruncate permits TRUNCATE on a table.
	PrivTruncate
	// PrivAll is the union of all table-level privileges (ALL [PRIVILEGES]).
	PrivAll TablePrivilege = PrivSelect | PrivInsert | PrivUpdate | PrivDelete | PrivTruncate
)

// PublicRole is the canonical name of the SQL PUBLIC pseudo-role.
const PublicRole = "PUBLIC"

// CreateRoleStmt represents CREATE ROLE / CREATE USER.
type CreateRoleStmt struct {
	Name        string
	Pos         int
	IfNotExists bool
	Superuser   bool
	Login       bool
	CreateDB    bool
	InRoles     []string
}

// AlterRoleStmt represents ALTER ROLE / ALTER USER.
type AlterRoleStmt struct {
	Name         string
	Pos          int
	HasSuperuser bool
	Superuser    bool
	HasLogin     bool
	Login        bool
	HasCreateDB  bool
	CreateDB     bool
}

// DropRoleStmt represents DROP ROLE / DROP USER.
type DropRoleStmt struct {
	Name     string
	Pos      int
	IfExists bool
}

// GrantStmt represents either:
//   - GRANT privileges ON [TABLE] obj [, ...] TO role [, ...]
//   - GRANT role1 [, ...] TO role2 [, ...]
type GrantStmt struct {
	IsRoleGrant bool
	Privileges  TablePrivilege
	Objects     []string
	Roles       []string
	Grantees    []string
	Pos         int
}

// RevokeStmt represents either:
//   - REVOKE privileges ON [TABLE] obj [, ...] FROM role [, ...]
//   - REVOKE role1 [, ...] FROM role2 [, ...]
type RevokeStmt struct {
	IsRoleRevoke bool
	Privileges   TablePrivilege
	Objects      []string
	Roles        []string
	Grantees     []string
	Pos          int
}

// SetRoleStmt represents SET ROLE role_name | NONE.
type SetRoleStmt struct {
	Role string
	None bool
	Pos  int
}

// ResetRoleStmt represents RESET ROLE.
type ResetRoleStmt struct {
	Pos int
}
