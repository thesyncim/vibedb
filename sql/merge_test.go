package sql

import "testing"

func TestParseMergeStatements(t *testing.T) {
	src := `MERGE INTO accounts AS a
		USING incoming_tx AS tx
		ON a.id = tx.account_id
		WHEN MATCHED AND tx.op = 'delete' THEN DELETE
		WHEN MATCHED AND tx.amount = 0 THEN DO NOTHING
		WHEN MATCHED THEN UPDATE SET balance = a.balance + tx.amount, note = tx.note
		WHEN NOT MATCHED AND tx.op = 'delete' THEN DO NOTHING
		WHEN NOT MATCHED THEN INSERT (id, balance, note) VALUES (tx.account_id, tx.amount, COALESCE(tx.note, 'init'))
		RETURNING id, balance`

	if got := KindOf(src); got != KindMerge {
		t.Fatalf("KindOf = %v, want KindMerge", got)
	}
	stmt, err := ParseStatement(src)
	if err != nil {
		t.Fatalf("ParseStatement: %v", err)
	}
	if stmt.Kind != KindMerge || stmt.Merge == nil {
		t.Fatalf("Kind = %v, Merge = %v", stmt.Kind, stmt.Merge)
	}
	if !stmt.ReturnsRows() {
		t.Fatalf("ReturnsRows() = false, want true for MERGE RETURNING")
	}
	m := stmt.Merge
	if m.TargetTable != "accounts" || m.TargetAlias != "a" {
		t.Fatalf("target = (%q, %q), want (accounts, a)", m.TargetTable, m.TargetAlias)
	}
	if m.SourceTable != "incoming_tx" || m.SourceAlias != "tx" {
		t.Fatalf("source = (%q, %q), want (incoming_tx, tx)", m.SourceTable, m.SourceAlias)
	}
	if m.OnCondSQL != "a.id = tx.account_id" {
		t.Fatalf("OnCondSQL = %q", m.OnCondSQL)
	}
	if len(m.Clauses) != 5 {
		t.Fatalf("len(Clauses) = %d, want 5", len(m.Clauses))
	}
	if !m.Clauses[0].Matched || m.Clauses[0].Action != MergeActionDelete {
		t.Fatalf("clause 0 = %+v", m.Clauses[0])
	}
	if !m.Clauses[1].Matched || m.Clauses[1].Action != MergeActionDoNothing {
		t.Fatalf("clause 1 = %+v", m.Clauses[1])
	}
	if !m.Clauses[2].Matched || m.Clauses[2].Action != MergeActionUpdate || len(m.Clauses[2].Assignments) != 2 {
		t.Fatalf("clause 2 = %+v", m.Clauses[2])
	}
	if m.Clauses[3].Matched || m.Clauses[3].Action != MergeActionDoNothing {
		t.Fatalf("clause 3 = %+v", m.Clauses[3])
	}
	if m.Clauses[4].Matched || m.Clauses[4].Action != MergeActionInsert || len(m.Clauses[4].Columns) != 3 || len(m.Clauses[4].ValueSQLs) != 3 {
		t.Fatalf("clause 4 = %+v", m.Clauses[4])
	}
	if m.ReturningSQL != "id, balance" {
		t.Fatalf("ReturningSQL = %q, want 'id, balance'", m.ReturningSQL)
	}

	// Subquery source & INSERT DEFAULT VALUES.
	sub := `MERGE INTO t USING (SELECT id, v FROM s WHERE v > 0) src ON t.id = src.id
		WHEN NOT MATCHED THEN INSERT DEFAULT VALUES`
	stmt2, err := ParseStatement(sub)
	if err != nil {
		t.Fatalf("ParseStatement subquery: %v", err)
	}
	if stmt2.Merge.SourceQuery == nil || stmt2.Merge.SourceAlias != "src" || !stmt2.Merge.Clauses[0].DefaultValues {
		t.Fatalf("subquery merge = %+v", stmt2.Merge)
	}
	if stmt2.ReturnsRows() {
		t.Fatalf("ReturnsRows() = true, want false without RETURNING")
	}

	// VALUES source with column alias list + EXPLAIN [ANALYZE] MERGE.
	valSrc := `MERGE INTO t AS dst
		USING (VALUES (1, 'a'), (2, 'b')) AS src(id, tag)
		ON dst.id = src.id
		WHEN MATCHED THEN UPDATE SET tag = src.tag
		WHEN NOT MATCHED THEN INSERT (id, tag) VALUES (src.id, src.tag)`
	stmt3, err := ParseStatement(valSrc)
	if err != nil {
		t.Fatalf("ParseStatement VALUES source: %v", err)
	}
	if stmt3.Kind != KindMerge || stmt3.Merge == nil || stmt3.Merge.SourceQuery == nil ||
		stmt3.Merge.SourceAlias != "src" || len(stmt3.Merge.SourceColumns) != 2 ||
		stmt3.Merge.SourceColumns[0] != "id" || stmt3.Merge.SourceColumns[1] != "tag" {
		t.Fatalf("VALUES merge = %+v", stmt3.Merge)
	}

	expStmt, err := ParseStatement(`EXPLAIN ANALYZE ` + valSrc)
	if err != nil {
		t.Fatalf("ParseStatement EXPLAIN ANALYZE MERGE: %v", err)
	}
	if expStmt.Kind != KindMerge || !expStmt.Explain || !expStmt.Analyze || !expStmt.ReturnsRows() || expStmt.Merge == nil {
		t.Fatalf("EXPLAIN ANALYZE MERGE = %+v", expStmt)
	}

	// Invalid MERGE forms.
	invalid := []string{
		`MERGE INTO t USING s ON t.id = s.id`,
		`MERGE INTO t USING (SELECT 1) ON t.id = 1 WHEN MATCHED THEN DELETE`,
		`MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN INSERT (id) VALUES (1)`,
		`MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN DELETE`,
		`MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, v) VALUES (1)`,
	}
	for _, q := range invalid {
		if _, err := ParseStatement(q); err == nil {
			t.Errorf("expected error for %q, got nil", q)
		}
	}
}
