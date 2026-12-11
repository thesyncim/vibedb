package sql

// CreateViewStmt is one durable ordinary-view or materialized-view definition.
// Query is the parsed body used for immediate validation; QuerySQL is the
// normalized, self-owned body persisted by catalog adapters and reparsed on
// reopen. Views never carry bind parameters: a stored definition has no
// execution that could supply their values.
type CreateViewStmt struct {
	Name         string
	Columns      []string
	ColumnPos    []int
	Query        *SelectStmt
	QuerySQL     string
	Pos          int
	QueryPos     int
	Materialized bool
	OrReplace    bool
	IfNotExists  bool
	WithNoData   bool
}

// DropViewStmt removes one ordinary view or materialized view. RESTRICT is the
// only implemented dependency behavior and is also the default; CASCADE is
// parsed and refused rather than silently weakened.
type DropViewStmt struct {
	Name         string
	IfExists     bool
	Restrict     bool
	Materialized bool
	Pos          int
	BehaviorPos  int
}

// RefreshMaterializedViewStmt refreshes a materialized view's stored rows from
// its persisted query definition.
type RefreshMaterializedViewStmt struct {
	Name         string
	Concurrently bool
	WithNoData   bool
	Pos          int
}

// AnalyzeStmt collects compact table and column statistics for one named table
// (optionally restricted to an explicit column list) or for every table in the
// catalog when Table is empty.
type AnalyzeStmt struct {
	Table     string
	Columns   []string
	ColumnPos []int
	Pos       int
}
