package query

import (
	"testing"
)

func TestSQL3VLLoweringSubqueryAndEmptyIn(t *testing.T) {
	// Verify empty IN subquery lowering produces total FALSE (so NOT IN is total TRUE
	// even for NULL rows) rather than guarding with NOT (x IS NULL).
	stmt, err := PrepareStatement(`SELECT id FROM t1 WHERE a NOT IN (SELECT c FROM t2 WHERE 1 = 0)`)
	if err != nil {
		t.Fatalf("PrepareStatement NOT IN empty subquery: %v", err)
	}
	defer stmt.Release()

	stmt.nested.subqueries[0].preview = false
	stmt.nested.subqueries[0].exists = false
	stmt.nested.subqueries[0].hasNull = false
	stmt.nested.subqueries[0].values = nil

	form, err := stmt.subqueryInForm(stmt.tree.Where, stmt.spec(stmt.tree.Where.Path))
	if err != nil {
		t.Fatalf("subqueryInForm: %v", err)
	}
	if !form.total {
		t.Fatalf("empty IN subquery must be total so NULL NOT IN (empty) is TRUE")
	}
	if !alwaysFalse(stmt.resolve(form, true)) {
		t.Fatalf("empty IN subquery TRUE branch must be alwaysFalse")
	}
	notInPred := stmt.resolve(form, false)
	if !(alwaysTrue(notInPred) || (notInPred.kind == predNot && len(notInPred.kids) == 1 && alwaysFalse(notInPred.kids[0]))) {
		t.Fatalf("empty IN subquery FALSE branch (NOT IN) must be unconditional true, got kind=%v kids=%d", notInPred.kind, len(notInPred.kids))
	}

	// Verify a NULL-containing empty value list remains non-total UNKNOWN.
	stmt.nested.subqueries[0].hasNull = true
	formNull, err := stmt.subqueryInForm(stmt.tree.Where, stmt.spec(stmt.tree.Where.Path))
	if err != nil {
		t.Fatalf("subqueryInForm with NULL: %v", err)
	}
	if formNull.total || !formNull.noFalse {
		t.Fatalf("IN (NULL) subquery must be non-total with noFalse=true, got total=%v noFalse=%v",
			formNull.total, formNull.noFalse)
	}
}

func TestSQL3VLPrepareScalarAndInSubqueryPredicates(t *testing.T) {
	queries := []string{
		`SELECT t1.id FROM t1 WHERE (t1.a > (SELECT MIN(t2.c) FROM t2 WHERE t2.t1_id = t1.id)) IS NULL`,
		`SELECT t1.id FROM t1 WHERE NOT (t1.a > (SELECT MIN(t2.c) FROM t2 WHERE t2.t1_id = t1.id))`,
		`SELECT t1.id FROM t1 WHERE NOT (t1.a IN (SELECT t2.c FROM t2))`,
		`SELECT t1.id FROM t1 WHERE (t1.a IN (SELECT t2.c FROM t2)) IS NULL`,
		`SELECT t1.id FROM t1 WHERE NOT (t1.a NOT IN (SELECT t2.c FROM t2))`,
		`SELECT t1.id FROM t1 WHERE (t1.a NOT IN (SELECT t2.c FROM t2)) IS NULL`,
		`SELECT t1.id FROM t1 WHERE (t1.a IN (SELECT t2.c FROM t2 WHERE t2.t1_id = t1.id)) IS NULL`,
		`SELECT t1.id FROM t1 WHERE (t1.a IN (SELECT t2.c FROM t2 GROUP BY t2.c)) IS NULL`,
		`SELECT t1.id FROM t1 WHERE CASE WHEN FALSE THEN (t1.a > (SELECT MIN(t2.c) FROM t2)) ELSE TRUE END`,
		`SELECT t1.id, t1.a, t2.id, t2.c, t2.d FROM t1 INNER JOIN t2 ON t1.id = t2.t1_id WHERE t1.flag IS NOT TRUE`,
		`SELECT t1.id, t1.a, t2.id, t2.c, t2.d FROM t1 INNER JOIN t2 ON t1.id = t2.t1_id WHERE t1.a BETWEEN NULL AND 5`,
		`SELECT t1.id, t1.a, t2.id, t2.c, t2.d FROM t1 INNER JOIN t2 ON t1.id = t2.t1_id WHERE t1.a IS DISTINCT FROM 0`,
		`SELECT t1.id, t1.a, t2.id, t2.c, t2.d FROM t1 INNER JOIN t2 ON t1.id = t2.t1_id WHERE NULLIF(t1.a, 0) IS NULL`,
	}
	for _, q := range queries {
		stmt, err := PrepareStatement(q)
		if err != nil {
			t.Fatalf("PrepareStatement %q failed: %v", q, err)
		}
		stmt.Release()
	}
}
