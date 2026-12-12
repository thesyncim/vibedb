package sql

// TablePrivilege is a compact bitmask of SQL object privileges.
type TablePrivilege uint8

const (
	// PrivSelect permits SELECT on a table, view, materialized view, or sequence.
	PrivSelect TablePrivilege = 1 << iota
	// PrivInsert permits INSERT into a table.
	PrivInsert
	// PrivUpdate permits UPDATE on a table or sequence.
	PrivUpdate
	// PrivDelete permits DELETE from a table.
	PrivDelete
	// PrivTruncate permits TRUNCATE on a table.
	PrivTruncate
	// PrivReferences permits FOREIGN KEY REFERENCES on a table.
	PrivReferences
	// PrivCreate permits CREATE within a schema or database.
	PrivCreate
	// PrivUsage permits USAGE on a schema, sequence, or database.
	PrivUsage

	// PrivAll is the union of standard DML table privileges (SELECT, INSERT,
	// UPDATE, DELETE, TRUNCATE).
	PrivAll TablePrivilege = PrivSelect | PrivInsert | PrivUpdate | PrivDelete | PrivTruncate
	// PrivAllTable is all table privileges including REFERENCES.
	PrivAllTable TablePrivilege = PrivAll | PrivReferences
	// PrivAllSchema is all schema privileges (CREATE, USAGE).
	PrivAllSchema TablePrivilege = PrivCreate | PrivUsage
	// PrivAllSequence is all sequence privileges (USAGE, SELECT, UPDATE).
	PrivAllSequence TablePrivilege = PrivUsage | PrivSelect | PrivUpdate
	// PrivAllDatabase is all database privileges (CREATE, USAGE).
	PrivAllDatabase TablePrivilege = PrivCreate | PrivUsage
	// PrivAllAny is the union of every defined privilege bit.
	PrivAllAny TablePrivilege = PrivSelect | PrivInsert | PrivUpdate | PrivDelete |
		PrivTruncate | PrivReferences | PrivCreate | PrivUsage
)

// GrantObjectType identifies the catalog object category targeted by GRANT/REVOKE.
type GrantObjectType uint8

const (
	GrantObjectTable GrantObjectType = iota
	GrantObjectSchema
	GrantObjectSequence
	GrantObjectDatabase
)

// String returns the canonical SQL keyword for t.
func (t GrantObjectType) String() string {
	switch t {
	case GrantObjectSchema:
		return "SCHEMA"
	case GrantObjectSequence:
		return "SEQUENCE"
	case GrantObjectDatabase:
		return "DATABASE"
	default:
		return "TABLE"
	}
}

// PublicRole is the canonical name of the SQL PUBLIC pseudo-role.
const PublicRole = "PUBLIC"

// CreateRoleStmt represents CREATE ROLE / CREATE USER.
type CreateRoleStmt struct {
	Name          string
	Pos           int
	IfNotExists   bool
	Superuser     bool
	Login         bool
	CreateDB      bool
	CreateRole    bool
	Inherit       bool
	HasInherit    bool
	BypassRLS     bool
	Replication   bool
	ConnLimit     int32
	HasConnLimit  bool
	Password      string
	HasPassword   bool
	PasswordNull  bool
	ValidUntil    string
	HasValidUntil bool
	InRoles       []string
}

// AlterRoleStmt represents ALTER ROLE / ALTER USER.
type AlterRoleStmt struct {
	Name           string
	Pos            int
	HasSuperuser   bool
	Superuser      bool
	HasLogin       bool
	Login          bool
	HasCreateDB    bool
	CreateDB       bool
	HasCreateRole  bool
	CreateRole     bool
	HasInherit     bool
	Inherit        bool
	HasBypassRLS   bool
	BypassRLS      bool
	HasReplication bool
	Replication    bool
	HasConnLimit   bool
	ConnLimit      int32
	HasPassword    bool
	Password       string
	PasswordNull   bool
	HasValidUntil  bool
	ValidUntil     string
	ValidUntilNull bool
}

// DropRoleStmt represents DROP ROLE / DROP USER.
type DropRoleStmt struct {
	Name     string
	Pos      int
	IfExists bool
}

// GrantStmt represents either:
//   - GRANT privileges ON [TABLE|SCHEMA|SEQUENCE|DATABASE] obj [, ...] TO role [, ...]
//   - GRANT role1 [, ...] TO role2 [, ...]
type GrantStmt struct {
	IsRoleGrant bool
	ObjectType  GrantObjectType
	Privileges  TablePrivilege
	Objects     []string
	Roles       []string
	Grantees    []string
	Pos         int
}

// RevokeStmt represents either:
//   - REVOKE privileges ON [TABLE|SCHEMA|SEQUENCE|DATABASE] obj [, ...] FROM role [, ...]
//   - REVOKE role1 [, ...] FROM role2 [, ...]
type RevokeStmt struct {
	IsRoleRevoke bool
	ObjectType   GrantObjectType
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
