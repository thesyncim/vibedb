//go:build !race

package driver

import "testing"

// Race builds randomly discard pooled batches.
func TestColumnarFKProbeAllocs(t *testing.T) {
	s := pagedProcedureSession(t, true, 0)
	ctx := t.Context()
	for _, q := range []string{
		"CREATE TABLE children (id BIGINT PRIMARY KEY, parent_id BIGINT) USING columnar",
		"INSERT INTO children (id,parent_id) VALUES (1,1),(2,2)",
	} {
		if _, err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	db := s.conn.db
	db.mu.Lock()
	defer db.mu.Unlock()
	plan := newFKMutationPlan(db, nil, ExprEnv{})
	defer plan.close()
	fk := foreignKeyMeta{Columns: []string{"/parent_id"}}
	vals := [][]byte{[]byte("-1")}
	ref := referencingFK{childTable: "children", fk: fk}
	hit := [][]byte{[]byte("1")}
	scan := func() {
		if rows, found, err := plan.childrenForAction(ctx, ref, hit, fkActionRestrict); err != nil || !found || rows != nil {
			t.Fatal(found, err)
		}
		rows, err := plan.scanReferencingChildren(ctx, "children", fk, vals, false)
		if err != nil || len(rows) != 0 {
			t.Fatal(len(rows), err)
		}
	}
	scan()
	if n := testing.AllocsPerRun(100, scan); n != 0 {
		t.Fatalf("warmed miss and existence check allocated %g times per scan", n)
	}
}
