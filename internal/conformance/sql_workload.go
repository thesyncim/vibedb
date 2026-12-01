package conformance

// SQLWorkloadGap is a reduced, synthetic SQL shape required by a PostgreSQL
// application workload that the embedded database/sql driver still refuses.
// docs/compatibility/sql-workload.md describes each gap and its scope. These
// are remaining execution gaps, not accepted parser-only checkboxes; the
// driver test fails when one starts executing, so the tracker stays true.
type SQLWorkloadGap struct {
	ID  string
	SQL string
}

var SQLWorkloadGaps = []SQLWorkloadGap{
	// ON CONFLICT arbitrates only on the declared primary key, single or
	// composite; a target naming other columns (a secondary unique key) is
	// refused.
	{"non_primary_key_conflict_target", `INSERT INTO compatibility_docs (id, n) VALUES ('a', 0) ON CONFLICT (n) DO NOTHING`},
	// database/sql has no copy channel; COPY FROM STDIN / TO STDOUT exist only
	// on the PostgreSQL wire endpoint.
	{"database_sql_copy", `COPY compatibility_docs FROM STDIN`},
}
