package driver

import (
	"testing"
)

func TestParseSimpleInsertLiteralAndZeroAllocs(t *testing.T) {
	var spec simpleInsertSpec
	const q = `INSERT INTO items (id, grp, val, body) VALUES (10001, 42, -7, 'distributed consensus raft')`
	if !parseSimpleInsertLiteral(q, &spec) {
		t.Fatalf("expected parse success for %q", q)
	}
	if spec.table != "items" || spec.nCols != 4 {
		t.Fatalf("unexpected header: table=%q nCols=%d", spec.table, spec.nCols)
	}
	if spec.cols[0] != "id" || spec.cols[1] != "grp" || spec.cols[2] != "val" || spec.cols[3] != "body" {
		t.Fatalf("unexpected cols: %v", spec.cols[:spec.nCols])
	}
	if spec.values[0].kind != simpleInsertLitInt || spec.values[0].i64 != 10001 ||
		spec.values[1].kind != simpleInsertLitInt || spec.values[1].i64 != 42 ||
		spec.values[2].kind != simpleInsertLitInt || spec.values[2].i64 != -7 ||
		spec.values[3].kind != simpleInsertLitText || spec.values[3].text != "distributed consensus raft" {
		t.Fatalf("unexpected values: %+v", spec.values[:spec.nCols])
	}

	// Trailing whitespace + semicolon accepted.
	if !parseSimpleInsertLiteral("  insert into t (a) values (1) ;  ", &spec) {
		t.Fatal("expected lowercase with semicolon to parse")
	}

	// Reject anything outside the narrow literal contract.
	for _, reject := range []string{
		`INSERT INTO s.t (a) VALUES (1)`,
		`INSERT INTO t (a) VALUES ($1)`,
		`INSERT INTO t (a) VALUES (NULL)`,
		`INSERT INTO t (a) VALUES (1), (2)`,
		`INSERT INTO t (a) VALUES (1) RETURNING a`,
		`INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING`,
		`INSERT INTO t (a) VALUES ('it''s')`,
		`INSERT INTO t (a) VALUES ('bad\esc')`,
		`INSERT INTO t (a) VALUES (1.5)`,
		`INSERT INTO t (a) VALUES (1e3)`,
		`INSERT INTO t (a, b) VALUES (1)`,
		`INSERT INTO t (a) VALUES (1, 2)`,
		`UPDATE t SET a = 1`,
	} {
		if parseSimpleInsertLiteral(reject, &spec) {
			t.Errorf("expected reject for %q", reject)
		}
	}

	allocs := testing.AllocsPerRun(200, func() {
		if !parseSimpleInsertLiteral(q, &spec) {
			t.Fatal("parse failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("parseSimpleInsertLiteral allocated %.2f allocs/run, want 0", allocs)
	}
}
