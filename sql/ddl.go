package sql

// The data-definition half of the abstract syntax tree: CREATE TABLE and
// CREATE INDEX.
//
// # The type vocabulary is JSON's
//
// A column has a JSON type and, for a type PostgreSQL gives assignment rules,
// the recorded SQL type (ColumnDef.SQLType). The JSON type is one of
//
//	NULL  BOOL  NUMBER  INTEGER  STRING  OBJECT  ARRAY
//
// INTEGER is the subset of NUMBER written without a fraction or an exponent. A
// stored number is compared by exact decimal value (query/scalar.go), so
// 9007199254740992 and 9007199254740993 stay distinct.
//
// The SQL type decides how a write assigns a value: the integer widths, the
// date and time types, UUID, BYTEA, VECTOR(n), VARCHAR(n), CHAR(n), NUMERIC and
// NUMERIC(p,s) convert and check it as PostgreSQL does. TEXT, VARCHAR without a
// length and CLOB are plain STRING. Types with no mapping are refused by name:
// BLOB, ENUM, RECORD, GEOMETRY, and the rest (see refusedTypeReason).

// A JSONType is a set of JSON types one column may hold. The values are a bit
// set so a column may accept several — which is how NULL is spelled: a column
// that may be absent or null is its type OR'd with TypeNull.
//
// The bits are declared here rather than reused from the store's SchemaType
// because a parser that depended on another package's constant values would be
// depending on them numerically; the lowering maps them across explicitly, one
// case per bit, so a renumbering on either side is a compile error rather than
// a silently permuted schema.
type JSONType uint16

const (
	// TypeNull is the JSON null value, and — because this engine treats an
	// absent path and an explicit null as one value — also an absent path.
	TypeNull JSONType = 1 << iota
	// TypeBool is true or false.
	TypeBool
	// TypeNumber is any JSON number.
	TypeNumber
	// TypeInteger is a JSON number written without a fraction or an exponent.
	// It is a subset of TypeNumber, not a sibling of it.
	TypeInteger
	// TypeString is a JSON string.
	TypeString
	// TypeArray is a JSON array.
	TypeArray
	// TypeObject is a JSON object.
	TypeObject
)

// TypeAny accepts every JSON value. Integer is omitted because it is already a
// subset of Number, exactly as the store's own SchemaAny omits it.
const TypeAny = TypeNull | TypeBool | TypeNumber | TypeString | TypeArray | TypeObject

// TypeAll is every bit this type defines, including TypeInteger. It exists so a
// consumer can check that a parsed column type holds no bit it does not
// understand — a check worth having because the value crosses a package
// boundary into a mapping that switches on each bit and would otherwise drop an
// unknown one silently.
const TypeAll = TypeAny | TypeInteger

// Append appends the canonical spelling of a type set to dst.
func (t JSONType) Append(dst []byte) []byte {
	if t == TypeAny {
		return append(dst, "ANY"...)
	}
	start := len(dst)
	for _, entry := range typeNames {
		if t&entry.bit != 0 {
			if len(dst) != start {
				dst = append(dst, '|')
			}
			dst = append(dst, entry.name...)
		}
	}
	if len(dst) == start {
		return append(dst, "ANY"...)
	}
	return dst
}

// String answers the canonical spelling of a type set.
func (t JSONType) String() string {
	switch t {
	case 0, TypeAny:
		return "ANY"
	case TypeNull:
		return "NULL"
	case TypeBool:
		return "BOOL"
	case TypeInteger:
		return "INTEGER"
	case TypeNumber:
		return "NUMBER"
	case TypeString:
		return "STRING"
	case TypeArray:
		return "ARRAY"
	case TypeObject:
		return "OBJECT"
	}
	var buf [64]byte
	return string(t.Append(buf[:0]))
}

var typeNames = [...]struct {
	bit  JSONType
	name string
}{
	{TypeNull, "NULL"}, {TypeBool, "BOOL"}, {TypeInteger, "INTEGER"},
	{TypeNumber, "NUMBER"}, {TypeString, "STRING"},
	{TypeArray, "ARRAY"}, {TypeObject, "OBJECT"},
}

// A CreateTableStmt is one parsed CREATE TABLE.
//
// A table is a table. A CREATE TABLE with no column list makes a
// table with no schema, which is the schemaless default and the shape most
// documents want; a column list makes one whose stored documents are validated
// against it on every write, by the schema the store already has.
//
// # PRIMARY KEY metadata and enforcement
//
// The declaration is parsed and validated in full. Lowering makes every key
// path a required scalar schema field and returns the paths as metadata to the
// storage adapter.
//
// This AST does not prescribe one physical encoding. The database/sql driver
// owns that policy at its catalog boundary: it requires one path, derives a
// canonical typed key from the document's value, and rejects a duplicate
// INSERT. Other consumers may support the compound declaration the parser
// carries, but must derive identity from those declared JSON values and choose
// a stable encoding.
//
// This separation is deliberate: the parser reports the declaration and the
// schema enforces its value domain; the adapter that maps a table onto storage
// owns the physical-key codec.
// TempTableOnCommit identifies the PostgreSQL ON COMMIT action for a
// session-scoped temporary table.
type TempTableOnCommit uint8

const (
	// OnCommitPreserveRows keeps temporary table rows across transaction commits (default).
	OnCommitPreserveRows TempTableOnCommit = iota
	// OnCommitDeleteRows truncates temporary table rows at the end of each transaction.
	OnCommitDeleteRows
	// OnCommitDrop drops the temporary table at the end of the current transaction.
	OnCommitDrop
)

// String returns the canonical SQL spelling of an ON COMMIT action.
func (a TempTableOnCommit) String() string {
	switch a {
	case OnCommitDeleteRows:
		return "DELETE ROWS"
	case OnCommitDrop:
		return "DROP"
	default:
		return "PRESERVE ROWS"
	}
}

type CreateTableStmt struct {
	// Table is the table created.
	Table string
	// Temporary records CREATE [LOCAL|GLOBAL] [TEMP|TEMPORARY] TABLE (or
	// CREATE TABLE pg_temp.<name>).
	Temporary bool
	// OnCommit records the ON COMMIT action for a temporary table.
	OnCommit TempTableOnCommit
	// Columns are the declared constraints, in source order. Nil for a table
	// declared without a column list, which is a table with no schema.
	Columns []ColumnDef
	// PrimaryKey holds the paths of the declared primary key, in the declared
	// order, or nil. A column-level PRIMARY KEY and a table-level PRIMARY KEY
	// (a, b) both land here, so a consumer never has to look in two places.
	PrimaryKey []*PathExpr
	// IfNotExists records IF NOT EXISTS, which makes an existing table a
	// no-op rather than an error.
	IfNotExists bool
	// UniqueConstraints holds table-level UNIQUE (col, ...) constraints.
	UniqueConstraints [][]*PathExpr
	// CheckConstraints holds table-level CHECK (...) constraints.
	CheckConstraints []*Expr
	CheckSQLs        []string
	CheckNames       []string
	// ForeignKeys holds all table-level and column-level FOREIGN KEY
	// constraints in declaration order.
	ForeignKeys []ForeignKeyDef
	// Excludes holds table-level EXCLUDE [USING gist] (...) constraints.
	Excludes []ExcludeConstraintDef
	// AsQuery holds the source SELECT for CREATE TABLE [IF NOT EXISTS] name AS SELECT ...
	AsQuery    *SelectStmt
	AsQuerySQL string
	// AccessMethod holds the optional PostgreSQL table access method from
	// CREATE TABLE ... USING <method> (e.g. "columnar"), lowercased.
	AccessMethod string
	// PartitionBy holds optional PARTITION BY RANGE (<col>) declaration.
	PartitionBy *PartitionSpec
	// PartitionOf holds optional CREATE TABLE ... PARTITION OF <parent> FOR VALUES ...
	PartitionOf *PartitionOfSpec
	// StorageOptions holds optional WITH (<key> = <val>, ...) storage options.
	StorageOptions []TableOption
	// Pos is the byte offset of the table name, PrimaryKeyPos of the
	// PRIMARY KEY clause.
	Pos           int
	PrimaryKeyPos int
}

// PartitionSpec describes declarative range partitioning on CREATE TABLE.
type PartitionSpec struct {
	Strategy string // "RANGE"
	Column   *PathExpr
	Pos      int
}

// PartitionBoundKind tags an endpoint of a range partition bound.
type PartitionBoundKind uint8

const (
	PartitionBoundNone PartitionBoundKind = iota
	PartitionBoundValue
	PartitionBoundMinValue
	PartitionBoundMaxValue
)

// PartitionBound describes one endpoint in FOR VALUES FROM (...) TO (...).
type PartitionBound struct {
	Kind  PartitionBoundKind
	Value Operand
	Pos   int
}

// PartitionOfSpec describes CREATE TABLE ... PARTITION OF <parent> FOR VALUES ...
// and ALTER TABLE <parent> ATTACH PARTITION <child> FOR VALUES ...
type PartitionOfSpec struct {
	Parent  string
	Default bool
	From    PartitionBound
	To      PartitionBound
	Pos     int
}

// TableOption records one key = value option from CREATE TABLE ... WITH (...).
type TableOption struct {
	Name  string
	Value string
	Pos   int
}

// A ColumnDef is one declared constraint: a path into the document and the JSON
// types it may hold.
//
// It is a path rather than a name because documents nest, and the constraint
// language should be able to say what the query language can say. "profile.tier
// STRING" is a real constraint on a real document shape; refusing it would make
// the schema describe only the top level of documents whose interesting parts
// are never at the top level.
// SerialKind identifies SMALLSERIAL, SERIAL, or BIGSERIAL shorthand column types.
type SerialKind uint8

const (
	SerialNone SerialKind = iota
	SerialSmall
	SerialInt
	SerialBig
)

// IdentityKind identifies GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY.
type IdentityKind uint8

const (
	IdentityNone IdentityKind = iota
	IdentityAlways
	IdentityByDefault
)

type ColumnDef struct {
	// Path is the constrained path.
	Path *PathExpr
	// Type is the set of JSON types the path may hold.
	Type JSONType
	// ExactNumeric records that the column was declared with an exact arbitrary-
	// precision decimal SQL type (NUMERIC, DECIMAL, MONEY) rather than binary
	// floating-point (DOUBLE PRECISION, FLOAT, REAL).
	ExactNumeric bool
	// SQLType records specialized PostgreSQL type names (DATE, TIME, TIMESTAMP,
	// TIMESTAMPTZ, UUID, BYTEA, NUMERIC, DOUBLE PRECISION, DATERANGE, TSVECTOR, VECTOR) for native
	// pgwire OID emission and pg_catalog introspection. Empty for ordinary
	// JSON/TEXT/BOOL/NUMBER.
	SQLType string
	// VectorDim records the declared dimension N for VECTOR(N) columns, or 0
	// when unbounded or not a vector column.
	VectorDim int
	// Required makes the path's absence a violation. It comes from NOT NULL and
	// from PRIMARY KEY. Note that absence and null are one value in this
	// engine, so Required means "present and not null" and a column declared
	// NOT NULL may not be omitted either — which is the same thing SQL means,
	// arrived at from the other direction.
	Required bool
	// PrimaryKey records that this column carried a column-level PRIMARY KEY.
	PrimaryKey bool
	// Unique records that this column carried an inline UNIQUE constraint.
	Unique bool
	// Serial records SMALLSERIAL, SERIAL, or BIGSERIAL.
	Serial SerialKind
	// Identity records GENERATED ALWAYS / BY DEFAULT AS IDENTITY.
	Identity        IdentityKind
	IdentityOptions *SequenceOptions
	// HasDefault and DefaultExpr record a column-level DEFAULT expression.
	HasDefault  bool
	DefaultExpr *ScalarExpr
	DefaultSQL  string
	// HasGenerated, GeneratedExpr, and GeneratedSQL record a
	// GENERATED ALWAYS AS (expr) STORED column definition.
	HasGenerated  bool
	GeneratedExpr *ScalarExpr
	GeneratedSQL  string
	// CheckExpr records an inline CHECK (...) predicate.
	CheckExpr *Expr
	CheckSQL  string
	CheckName string
	// References records an inline REFERENCES target table name.
	References string
	// ForeignKey records an inline REFERENCES constraint definition, if present.
	ForeignKey *ForeignKeyDef
	Pos        int

	// explicitNull distinguishes a nullable column (the SQL default) from one
	// that explicitly wrote NULL. A table-level PRIMARY KEY makes an
	// implicitly nullable column required, but must reject a contradictory
	// explicit NULL constraint.
	explicitNull bool
}

// ReferentialAction identifies the ON DELETE or ON UPDATE behavior of a
// FOREIGN KEY constraint.
type ReferentialAction uint8

const (
	ReferentialNoAction ReferentialAction = iota
	ReferentialRestrict
	ReferentialCascade
	ReferentialSetNull
	ReferentialSetDefault
)

// String returns the canonical SQL spelling of a referential action.
func (a ReferentialAction) String() string {
	switch a {
	case ReferentialRestrict:
		return "RESTRICT"
	case ReferentialCascade:
		return "CASCADE"
	case ReferentialSetNull:
		return "SET NULL"
	case ReferentialSetDefault:
		return "SET DEFAULT"
	default:
		return "NO ACTION"
	}
}

// ForeignKeyDef represents a column-level or table-level FOREIGN KEY constraint.
type ForeignKeyDef struct {
	Name       string
	Columns    []*PathExpr
	RefTable   string
	RefColumns []*PathExpr
	OnDelete   ReferentialAction
	OnUpdate   ReferentialAction
	Pos        int
}

// ExcludeElement represents one `<column> [opclass] WITH <operator>` entry in a
// PostgreSQL EXCLUDE [USING gist] (...) constraint.
type ExcludeElement struct {
	Path     *PathExpr
	OpClass  string
	Operator string // "=", "&&", "<>", "@>", "<@", etc.
	Pos      int
}

// ExcludeConstraintDef represents a PostgreSQL EXCLUDE [USING gist] (...)
// table constraint (for example bi-temporal no-overlap constraints).
type ExcludeConstraintDef struct {
	Name     string
	Method   string // default "gist"
	Elements []ExcludeElement
	Where    *Expr
	WhereSQL string
	Pos      int
}

// AlterTableAction identifies the specific ALTER TABLE operation.
type AlterTableAction uint8

const (
	AlterAddColumn AlterTableAction = iota
	AlterDropColumn
	AlterSetNotNull
	AlterDropNotNull
	AlterSetType
	AlterSetDefault
	AlterDropDefault
	AlterRenameColumn
	AlterRenameTable
	AlterAddConstraint
	AlterDropConstraint
	AlterRenameConstraint
	AlterOwnerTo
	AlterAttachPartition
	AlterDetachPartition
	AlterExpirePartitions
	AlterSeal
)

// AlterTableOp describes one sub-action in a single- or multi-action
// ALTER TABLE statement (e.g. ALTER TABLE t ADD COLUMN a TEXT, DROP COLUMN b).
type AlterTableOp struct {
	Action         AlterTableAction
	Column         ColumnDef
	ForeignKey     *ForeignKeyDef
	Exclude        *ExcludeConstraintDef
	PrimaryKey     []*PathExpr
	UniqueColumns  []*PathExpr
	OldName        string
	NewName        string
	UsingExpr      *ScalarExpr
	UsingSQL       string
	PartitionChild string
	PartitionBound *PartitionOfSpec
	ExpireBefore   *Operand
	IfNotExists    bool
	IfExists       bool
	Pos            int
}

// An AlterTableStmt alters an existing table's schema or metadata.
// Single-action top-level fields mirror Actions[0] so existing consumers
// continue to work unchanged; multi-action ALTER TABLE statements populate
// every sub-action in Actions in source order.
type AlterTableStmt struct {
	Action         AlterTableAction
	Table          string
	Only           bool
	Column         ColumnDef
	ForeignKey     *ForeignKeyDef
	Exclude        *ExcludeConstraintDef
	PrimaryKey     []*PathExpr
	UniqueColumns  []*PathExpr
	OldName        string
	NewName        string
	UsingExpr      *ScalarExpr
	UsingSQL       string
	PartitionChild string
	PartitionBound *PartitionOfSpec
	ExpireBefore   *Operand
	IfNotExists    bool
	IfExists       bool
	TableIfExists  bool
	Pos            int
	// Actions holds all sub-actions in source order (len >= 1 for a parsed ALTER TABLE).
	Actions []AlterTableOp
	// inlineAction avoids heap allocation for the common single-action case.
	inlineAction [1]AlterTableOp
}

// IndexStorageParam records one key = value option from a CREATE INDEX ... WITH (...)
// clause (for example m = 16, ef_construction = 64).
type IndexStorageParam struct {
	Name  string
	Value string
	Pos   int
}

// A CreateIndexStmt is one parsed CREATE [UNIQUE] INDEX.
//
// The indexed thing is a path, in the same path language everything else uses,
// so an index on "profile.region" indexes what a WHERE on "profile.region"
// reads. Several paths make a compound index, which the engine's exact index
// already supports as an order-sensitive key.
type CreateIndexStmt struct {
	// Unique records UNIQUE. Its enforcement belongs to the catalog/storage
	// adapter that creates the index; carrying it in the AST prevents a unique
	// declaration from being weakened into an ordinary lookup index.
	Unique bool
	// Name is the index's name. It is optional in the grammar; when the
	// statement gives none, a lowering pass derives one from the paths, because
	// the store's index catalog is keyed by name and an unnamed index would
	// have no way to be dropped or reported.
	Name string
	// HasName records whether the name was written, so a diagnostic can echo
	// the statement back accurately.
	HasName bool
	// Table is the table indexed.
	Table string
	// Method names the index access method: "" is the engine's exact scalar
	// posting index (including explicit USING btree), "tin" is full-text search
	// over one text path, and "hnsw", "gin", "gist" preserve PostgreSQL access
	// methods.
	Method string
	// Paths are the indexed paths in declared order. One path is a column
	// index; several form an order-sensitive compound key.
	Paths []*PathExpr
	// HasExpr records that a key was an expression, first at ExprPos. Paths
	// then holds the first column that the expression reads.
	HasExpr bool
	ExprPos int
	// OpClasses holds optional per-path PostgreSQL operator class names
	// (for example "vector_cosine_ops", "gin_trgm_ops"), parallel to Paths,
	// or nil when no operator class was written.
	OpClasses []string
	// WithParams holds optional storage parameters from WITH (k = v, ...).
	WithParams []IndexStorageParam
	// Include holds optional covering INCLUDE (...) paths.
	Include []*PathExpr
	// Where holds an optional partial-index WHERE predicate.
	Where *Expr
	// IfNotExists records IF NOT EXISTS.
	IfNotExists bool
	// Pos is the byte offset of the table name.
	Pos int
}

// CheckUnique refuses a unique index whose rule the engines would enforce
// differently from what src declares. An index stores column values of every
// row, so it can keep neither an expression's value unique nor a condition's
// rows. A lookup index on the same declaration only holds more than it needs.
func (s *CreateIndexStmt) CheckUnique(src string) error {
	switch {
	case !s.Unique:
		return nil
	case s.HasExpr:
		return newFeatureNotSupportedError(src, s.ExprPos, "CREATE UNIQUE INDEX on an expression is not supported: index a stored generated column instead")
	case s.Where != nil:
		return newFeatureNotSupportedError(src, s.Pos, "CREATE UNIQUE INDEX with WHERE is not supported: the index would apply to every row")
	case s.Method != "":
		return newFeatureNotSupportedError(src, s.Pos, "access method "+s.Method+" does not support unique indexes")
	}
	return nil
}
