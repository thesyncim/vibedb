package driver

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/query"
)

var (
	// ErrTableNotFound reports a statement naming a table absent from the SQL
	// catalog. Errors wrap this sentinel and retain the table name in their text.
	ErrTableNotFound = errors.New("vibedb: SQL table does not exist")
	// ErrTableExists reports CREATE TABLE without IF NOT EXISTS naming an
	// existing catalog entry.
	ErrTableExists = errors.New("vibedb: SQL table already exists")
	// ErrColumnExists reports ALTER TABLE ADD COLUMN without IF NOT EXISTS
	// naming a path already present in the table's declared schema.
	ErrColumnExists = errors.New("vibedb: SQL column already exists")
	// ErrViewNotFound reports a statement naming an ordinary view absent from
	// the durable SQL catalog.
	ErrViewNotFound = errors.New("vibedb: SQL view does not exist")
	// ErrViewExists reports CREATE VIEW naming an existing relation.
	ErrViewExists = errors.New("vibedb: SQL view already exists")
	// ErrViewChanged reports execution of a prepared plan after its view was
	// dropped or replaced. The statement must be prepared again.
	ErrViewChanged = errors.New("vibedb: prepared SQL view definition changed")
	// ErrDependentObjects reports RESTRICT preventing a table or view removal.
	ErrDependentObjects = errors.New("vibedb: dependent SQL views exist")
	// ErrDuplicateViewColumn reports a view whose durable relation schema would
	// contain an ambiguous duplicate output name.
	ErrDuplicateViewColumn = errors.New("vibedb: duplicate SQL view output column")
	// ErrWrongObjectType reports relation DDL naming an existing relation of a
	// different kind, such as DROP VIEW applied to a table. IF EXISTS does not
	// suppress this error because the named object exists.
	ErrWrongObjectType = errors.New("vibedb: wrong SQL relation object type")
	// ErrMaterializedViewNotFound reports a statement naming a materialized view
	// absent from the durable SQL catalog.
	ErrMaterializedViewNotFound = errors.New("vibedb: SQL materialized view does not exist")
	// ErrMaterializedViewExists reports CREATE MATERIALIZED VIEW without IF NOT
	// EXISTS naming an existing relation.
	ErrMaterializedViewExists = errors.New("vibedb: SQL materialized view already exists")
	// ErrMaterializedViewNotPopulated reports SELECT or ANALYZE on a materialized
	// view that has not been populated (PostgreSQL SQLSTATE 55000).
	ErrMaterializedViewNotPopulated = errors.New("vibedb: materialized view has not been populated")
	// ErrIndexExists reports CREATE INDEX without IF NOT EXISTS naming an
	// existing index.
	ErrIndexExists = errors.New("vibedb: SQL index already exists")
	// ErrIndexNotFound reports a storage replacement request naming an index
	// absent from the table's cataloged exact-index definitions.
	ErrIndexNotFound = errors.New("vibedb: SQL index does not exist")
	// ErrIndexAmbiguous reports unqualified DROP INDEX when the same table-local
	// index name exists on more than one table.
	ErrIndexAmbiguous = errors.New("vibedb: SQL index name is ambiguous")
	// ErrIndexBuildInProgress reports a second CREATE INDEX on a table whose
	// online build has not reached its atomic catalog cutover.
	ErrIndexBuildInProgress = errors.New("vibedb: SQL index build is already in progress")
	// ErrDuplicatePrimaryKey reports an INSERT whose document-derived primary
	// key already exists, or appears twice in one VALUES batch. INSERT never
	// replaces; UPDATE is the explicit replacement operation.
	ErrDuplicatePrimaryKey = errors.New("vibedb: INSERT primary key already exists")
	// ErrUniqueConstraint reports a CREATE UNIQUE INDEX or row mutation whose
	// final table image would give one non-null exact scalar tuple to more than
	// one primary key. It is separate from ErrDuplicatePrimaryKey so protocol
	// adapters can retain the violated secondary-index identity while mapping
	// both errors to SQLSTATE 23505.
	ErrUniqueConstraint = errors.New("vibedb: unique index constraint violation")
	// ErrForeignKeyViolation reports an INSERT, UPDATE, DELETE, or ALTER TABLE
	// ADD FOREIGN KEY that violates a referential integrity constraint
	// (PostgreSQL SQLSTATE 23503).
	ErrForeignKeyViolation = errors.New("vibedb: foreign key constraint violation")
	// ErrInvalidForeignKey reports a CREATE TABLE or ALTER TABLE ADD FOREIGN KEY
	// whose referenced columns do not match a PRIMARY KEY or UNIQUE constraint
	// or have mismatched column counts (PostgreSQL SQLSTATE 42830).
	ErrInvalidForeignKey = errors.New("vibedb: invalid foreign key definition")
	// ErrConstraintNotFound reports ALTER TABLE DROP CONSTRAINT naming a
	// constraint absent from the table (PostgreSQL SQLSTATE 42704).
	ErrConstraintNotFound = errors.New("vibedb: constraint does not exist")
	// ErrConstraintExists reports CREATE TABLE or ALTER TABLE ADD CONSTRAINT
	// naming a constraint that already exists on the table (PostgreSQL SQLSTATE 42710).
	ErrConstraintExists = errors.New("vibedb: constraint already exists")
	// ErrInvalidTableDefinition reports an invalid table/column constraint
	// alteration such as dropping NOT NULL on a PRIMARY KEY column or setting a
	// DEFAULT on a generated/identity column (PostgreSQL SQLSTATE 42P16).
	ErrInvalidTableDefinition = errors.New("vibedb: invalid table definition")
	// ErrUpsertCardinality reports an ON CONFLICT DO UPDATE candidate batch
	// whose canonical primary key occurs more than once. Updating the same row
	// twice in one statement is order-dependent, so the complete statement is
	// refused and nothing is published. It also classifies as query's generic
	// cardinality violation for SQLSTATE 21000 adapters.
	ErrUpsertCardinality = fmt.Errorf(
		"%w: ON CONFLICT DO UPDATE cannot affect the same row twice",
		query.ErrCardinalityViolation,
	)
	// ErrUpdatePrimaryKey reports a whole-document UPDATE whose replacement
	// derives a different primary key from a selected row. One constant
	// replacement document therefore cannot update several distinct primary
	// keys in a single statement; use an explicit transaction with one
	// replacement document per key.
	ErrUpdatePrimaryKey = errors.New("vibedb: UPDATE cannot change a document's primary key")
	// ErrReadOnlyTransaction reports DML or DDL attempted in a read-only
	// transaction.
	ErrReadOnlyTransaction = errors.New("vibedb: mutation attempted in a read-only transaction")
	// ErrDDLInTransaction reports schema or storage-definition DDL attempted
	// between BEGIN and COMMIT/ROLLBACK.
	ErrDDLInTransaction = errors.New("vibedb: schema definitions cannot run inside a transaction")
	// ErrUnsupportedIsolation reports a requested transaction isolation level
	// other than Read Committed, Repeatable Read/Snapshot, or Serializable.
	ErrUnsupportedIsolation = errors.New("vibedb: unsupported transaction isolation level")
	// ErrTransactionTooLarge reports a transaction whose distinct write keys
	// exceed the collection's atomic WriteBatch reservation.
	ErrTransactionTooLarge = errors.New("vibedb: transaction exceeds the collection write-batch bound")
	// ErrTransactionUnsupportedLane reports an ordered-primary durability lane
	// that cannot publish a transactional batch.
	ErrTransactionUnsupportedLane = errors.New("vibedb: transaction is unsupported by the table's durability lane")
	// ErrTransactionConflict reports a first-committer-wins conflict. Nothing
	// from the transaction was published.
	ErrTransactionConflict = errors.New("vibedb: transaction conflict")
	// ErrTooManySavepoints reports that a transaction exceeded the bounded
	// SAVEPOINT nesting depth (64).
	ErrTooManySavepoints = errors.New("vibedb: too many SAVEPOINT marks")
	// ErrSavepointNotFound reports RELEASE or ROLLBACK TO naming a mark that
	// is not on the transaction's savepoint stack.
	ErrSavepointNotFound = errors.New("vibedb: SAVEPOINT does not exist")
	// ErrJoinMaterializationTooLarge reports a JOIN whose durable inputs cannot
	// be expanded through the heap fan-out executor within the query memory
	// budget. No query execution has begun when this is returned.
	ErrJoinMaterializationTooLarge = errors.New("vibedb: join materialization exceeds the query memory bound")
	// ErrCatalogTooLarge reports a SQL catalog whose prospective or on-disk
	// encoding exceeds the bounded metadata budget. The catalog is rejected
	// before an unbounded read or JSON encoding allocation.
	ErrCatalogTooLarge = errors.New("vibedb: SQL catalog exceeds the metadata size bound")
	// ErrCatalogCorrupt reports a SQL catalog file whose domain-separated
	// SHA-256 integrity envelope is missing, truncated, malformed, or fails
	// checksum verification.
	ErrCatalogCorrupt = errors.New("vibedb: SQL catalog integrity check failed")
	// ErrSequenceStateCorrupt reports a SQL sequence state file (.sequences)
	// whose domain-separated SHA-256 integrity envelope is missing, truncated,
	// malformed, or fails checksum verification.
	ErrSequenceStateCorrupt = errors.New("vibedb: SQL sequence state integrity check failed")
	// ErrTooManyTables reports a catalog whose table count would exceed the
	// database's bounded metadata and eagerly opened durable-handle budget.
	ErrTooManyTables = errors.New("vibedb: SQL catalog exceeds the table-count bound")
	// ErrTooManyViews bounds the durable view graph and reopen validation work.
	ErrTooManyViews = errors.New("vibedb: SQL catalog exceeds the view-count bound")
	// ErrSequenceNotFound reports a statement or function naming a sequence
	// absent from the durable SQL catalog.
	ErrSequenceNotFound = errors.New("vibedb: SQL sequence does not exist")
	// ErrSequenceExists reports CREATE SEQUENCE without IF NOT EXISTS naming an
	// existing sequence or relation.
	ErrSequenceExists = errors.New("vibedb: SQL sequence already exists")
	// ErrSequenceExhausted reports nextval reaching MAXVALUE or MINVALUE on a
	// NO CYCLE sequence (PostgreSQL SQLSTATE 2200H).
	ErrSequenceExhausted = errors.New("vibedb: sequence generator limit exceeded")
	// ErrSequenceStateNotInitialized reports currval or lastval called before
	// nextval has been invoked in the current session (PostgreSQL SQLSTATE 55000).
	ErrSequenceStateNotInitialized = errors.New("vibedb: sequence value is not yet defined in this session")
	// ErrSequenceValueOutOfRange reports setval or sequence value outside
	// [MINVALUE, MAXVALUE] (PostgreSQL SQLSTATE 22003).
	ErrSequenceValueOutOfRange = errors.New("vibedb: sequence value is out of bounds")
	// ErrInvalidSequenceDefinition reports invalid CREATE/ALTER SEQUENCE
	// options such as INCREMENT 0 or CACHE <= 0 (PostgreSQL SQLSTATE 22023).
	ErrInvalidSequenceDefinition = errors.New("vibedb: invalid SQL sequence definition")
	// ErrIdentityAlwaysViolation reports INSERT supplying a non-DEFAULT value
	// for a GENERATED ALWAYS AS IDENTITY column without OVERRIDING SYSTEM VALUE
	// (PostgreSQL SQLSTATE 428C9).
	ErrIdentityAlwaysViolation = errors.New("vibedb: cannot insert a non-DEFAULT value into GENERATED ALWAYS AS IDENTITY column")
	// ErrTooManySequences bounds the durable sequence catalog.
	ErrTooManySequences = errors.New("vibedb: SQL catalog exceeds the sequence-count bound")
	// ErrTooManyRetiredTables bounds old storage incarnations whose active
	// snapshots prevent immediate descriptor release and physical cleanup.
	ErrTooManyRetiredTables = errors.New("vibedb: too many SQL table incarnations are retiring")
	// ErrTooManyStorageFiles bounds recovery work in the private SQL table
	// directory before any durable collection handles are opened.
	ErrTooManyStorageFiles = errors.New("vibedb: SQL table storage recovery exceeds its entry bound")
	// ErrArgumentsTooLarge reports one execution whose aggregate string,
	// exact-number, and document argument payload exceeds the connection's
	// bounded binding workspace.
	ErrArgumentsTooLarge = errors.New("vibedb: SQL arguments exceed the execution payload bound")
	// ErrCrossShardWrite reports a multi-row INSERT whose rows do not all route
	// to one physical shard. The current contract dispatches each write to a
	// single shard, so a cross-shard batch is refused before any target
	// receives work.
	ErrCrossShardWrite = errors.New("vibedb: cross-shard write unsupported")
	// ErrShardKeyImmutable reports a whole-document UPDATE whose replacement would
	// move a row to a different shard by changing a shard-key column. A shard-key
	// move is an explicit delete-plus-insert workflow, not an UPDATE.
	ErrShardKeyImmutable = errors.New("vibedb: shard key is immutable")
	// ErrScatterWrite reports a distributed UPDATE or DELETE whose predicate does
	// not resolve to exactly one physical shard. The current contract rejects
	// unknown, targeted multi-shard, and scatter writes before dispatch.
	ErrScatterWrite = errors.New("vibedb: write does not resolve to a single shard")
	// ErrShardKeyNotLocal reports a placed table whose primary or unique key does
	// not contain every shard-key column. Per-shard uniqueness would otherwise
	// stop being global uniqueness, so the placement is refused when it is bound.
	ErrShardKeyNotLocal = errors.New("vibedb: unique or primary key does not contain every shard-key column")
	// ErrPermissionDenied reports an operation refused by SQL role-based access
	// control (PostgreSQL SQLSTATE 42501).
	ErrPermissionDenied = errors.New("vibedb: permission denied")
	// ErrRoleNotFound reports a statement naming a SQL role absent from the
	// durable catalog (PostgreSQL SQLSTATE 42704).
	ErrRoleNotFound = errors.New("vibedb: role does not exist")
	// ErrRoleExists reports CREATE ROLE without IF NOT EXISTS naming an
	// existing role (PostgreSQL SQLSTATE 42710).
	ErrRoleExists = errors.New("vibedb: role already exists")
	// ErrRoleCycle reports a role membership grant that would create a cycle
	// (PostgreSQL SQLSTATE 0LP01).
	ErrRoleCycle = errors.New("vibedb: role membership cycle detected")
	// ErrTooManyRoles bounds the durable SQL role catalog.
	ErrTooManyRoles = errors.New("vibedb: SQL catalog exceeds the role-count bound")
	// ErrLockNotAvailable reports a SELECT ... FOR UPDATE/SHARE NOWAIT
	// refusal when a target row is locked by another transaction
	// (PostgreSQL SQLSTATE 55P03).
	ErrLockNotAvailable = errors.New("vibedb: could not obtain lock on row")
	// ErrDeadlockDetected reports a row-lock deadlock or Wait-Die abort
	// (PostgreSQL SQLSTATE 40P01).
	ErrDeadlockDetected = errors.New("vibedb: deadlock detected")
)

// DeadlockDetectedError is a typed deadlock refusal carrying PostgreSQL
// SQLSTATE 40P01 (deadlock_detected) and unwrapping to ErrDeadlockDetected.
type DeadlockDetectedError struct {
	Detail string
}

func (e *DeadlockDetectedError) Error() string {
	if e == nil || e.Detail == "" {
		return ErrDeadlockDetected.Error()
	}
	return fmt.Sprintf("%v: %s", ErrDeadlockDetected, e.Detail)
}

func (e *DeadlockDetectedError) Unwrap() error { return ErrDeadlockDetected }

// SQLState returns PostgreSQL SQLSTATE 40P01 (deadlock_detected).
func (e *DeadlockDetectedError) SQLState() string { return "40P01" }

// LockNotAvailableError is a typed row-lock refusal carrying PostgreSQL
// SQLSTATE 55P03 (lock_not_available) and unwrapping to ErrLockNotAvailable.
type LockNotAvailableError struct {
	Table string
}

func (e *LockNotAvailableError) Error() string {
	if e == nil || e.Table == "" {
		return ErrLockNotAvailable.Error()
	}
	return fmt.Sprintf("%v in relation %q", ErrLockNotAvailable, e.Table)
}

func (e *LockNotAvailableError) Unwrap() error { return ErrLockNotAvailable }

// SQLState returns PostgreSQL SQLSTATE 55P03 (lock_not_available).
func (e *LockNotAvailableError) SQLState() string { return "55P03" }

// PermissionDeniedError is a typed RBAC refusal carrying PostgreSQL SQLSTATE
// 42501 and unwrapping to ErrPermissionDenied.
type PermissionDeniedError struct {
	Detail string
}

func (e *PermissionDeniedError) Error() string {
	if e == nil || e.Detail == "" {
		return ErrPermissionDenied.Error()
	}
	return fmt.Sprintf("%v: %s", ErrPermissionDenied, e.Detail)
}

func (e *PermissionDeniedError) Unwrap() error { return ErrPermissionDenied }

// SQLState returns PostgreSQL SQLSTATE 42501 (insufficient_privilege).
func (e *PermissionDeniedError) SQLState() string { return "42501" }

// tableDependencyError preserves the source location of a physical relation
// across prepare-time validation and execution-time catalog revalidation. It
// wraps ErrTableNotFound so database/sql callers retain errors.Is semantics;
// protocol adapters may use Position without matching message text.
type tableDependencyError struct {
	name        string
	pos         int
	transaction bool
}

type viewDependencyError struct {
	name        string
	pos         int
	transaction bool
}

func (e *viewDependencyError) Error() string {
	if e.transaction {
		return fmt.Sprintf(
			"%v: %q was not present when the transaction began",
			ErrViewChanged, e.name,
		)
	}
	return fmt.Sprintf("%v: %q", ErrViewChanged, e.name)
}

func (e *viewDependencyError) Unwrap() error { return ErrViewChanged }

func (e *viewDependencyError) Position() int { return e.pos }

func (e *tableDependencyError) Error() string {
	if e.transaction {
		return fmt.Sprintf(
			"%v: %q was not present when the transaction began",
			ErrTableNotFound, e.name,
		)
	}
	return fmt.Sprintf("%v: %q", ErrTableNotFound, e.name)
}

func (e *tableDependencyError) Unwrap() error { return ErrTableNotFound }

// Position returns the zero-based SQL byte offset of the missing relation.
func (e *tableDependencyError) Position() int { return e.pos }

func missingTableDependency(name string, pos int, transaction bool) error {
	return &tableDependencyError{name: name, pos: pos, transaction: transaction}
}
