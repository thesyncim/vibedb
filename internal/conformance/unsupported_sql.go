package conformance

// UnsupportedSQLCase is one leading SQL feature whose refusal must have the
// same typed reason through database/sql and pgwire.
type UnsupportedSQLCase struct {
	ID             string
	Statement      string
	ReasonContains string
}

// UnsupportedSQLCases is intentionally small but crosses the major missing
// statement families. The SQL parser owns the complete taxonomy; this manifest
// makes both public adapters execute representative entries from it, and each
// entry is refused by both with the same reason.
var UnsupportedSQLCases = []UnsupportedSQLCase{
	{ID: "lock", Statement: "LOCK TABLE docs IN ACCESS EXCLUSIVE MODE", ReasonContains: "there is no SQL lock manager"},
	{ID: "maintenance", Statement: "VACUUM docs", ReasonContains: "storage maintenance"},
	{ID: "declare_cursor", Statement: "DECLARE docs_cursor CURSOR FOR SELECT id FROM docs", ReasonContains: "cursors are not supported"},
	{ID: "recursive_search", Statement: "WITH RECURSIVE x(id) AS (SELECT id FROM docs UNION ALL SELECT id FROM x) SEARCH DEPTH FIRST BY id SET ord SELECT id FROM x", ReasonContains: "SEARCH"},
	{ID: "create_property_graph", Statement: "CREATE PROPERTY GRAPH docs_graph VERTEX TABLES (docs KEY (id)) EDGE TABLES (docs AS revisions SOURCE KEY (id) REFERENCES docs DESTINATION KEY (parent_id) REFERENCES docs (id))", ReasonContains: "CREATE PROPERTY GRAPH is not supported"},
	{ID: "drop_property_graph", Statement: "DROP PROPERTY GRAPH IF EXISTS docs_graph", ReasonContains: "DROP PROPERTY GRAPH is not supported"},
}
